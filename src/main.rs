mod actions;

use actions::*;

use anyhow::Result;
use base64::{Engine as _, engine::general_purpose};
use futures_util::StreamExt;
use openaction::*;
use std::collections::HashMap;
use zbus::fdo::DBusProxy;
use zbus::{
	CacheProperties, Connection, MatchRule, MessageStream, MessageType, Proxy, ProxyBuilder,
};
use zvariant::Value;

async fn fetch_and_convert_to_data_url(url: &str) -> Result<String> {
	let bytes = if url.starts_with("data:") {
		return Ok(url.to_owned());
	} else if url.starts_with("file:") {
		let path = url.trim_start_matches("file://");
		std::fs::read(path)?
	} else {
		let response = reqwest::get(url).await?;
		response.bytes().await?.to_vec()
	};

	let mime_type = infer::get(&bytes)
		.map(|info| info.mime_type())
		.unwrap_or("application/octet-stream");
	let base64_data = general_purpose::STANDARD.encode(&bytes);
	Ok(format!("data:{};base64,{}", mime_type, base64_data))
}

const MPRIS_PREFIX: &str = "org.mpris.MediaPlayer2.";
const PLAYERCTLD: &str = "org.mpris.MediaPlayer2.playerctld";

static SESSION: tokio::sync::OnceCell<Connection> = tokio::sync::OnceCell::const_new();

async fn session() -> Result<&'static Connection> {
	Ok(SESSION.get_or_try_init(Connection::session).await?)
}

// Uncached: a caching proxy subscribes to the player's signals on the shared
// connection, and one is built for every lookup.
async fn player_proxy(conn: &Connection, name: String) -> Result<Proxy<'static>> {
	Ok(ProxyBuilder::new_bare(conn)
		.destination(name)?
		.path("/org/mpris/MediaPlayer2")?
		.interface("org.mpris.MediaPlayer2.Player")?
		.cache_properties(CacheProperties::No)
		.build()
		.await?)
}

async fn playback_status(conn: &Connection, name: &str) -> Option<String> {
	player_proxy(conn, name.to_owned())
		.await
		.ok()?
		.get_property("PlaybackStatus")
		.await
		.ok()
}

/// Picks the player to control: playerctld when it is running (it tracks the most
/// recently active player, as desktop media controls do), otherwise the first
/// player that is playing, otherwise the first player.
async fn find_active_player(conn: &Connection) -> Result<String> {
	let names: Vec<String> = conn
		.call_method(
			Some("org.freedesktop.DBus"),
			"/org/freedesktop/DBus",
			Some("org.freedesktop.DBus"),
			"ListNames",
			&(),
		)
		.await?
		.body()?;
	let players: Vec<String> = names
		.into_iter()
		.filter(|name| name.starts_with(MPRIS_PREFIX))
		.collect();

	// playerctld stays on the bus with no players left; its properties then fail.
	if players.iter().any(|name| name == PLAYERCTLD)
		&& playback_status(conn, PLAYERCTLD).await.is_some()
	{
		return Ok(PLAYERCTLD.to_owned());
	}

	for name in players.iter().filter(|name| *name != PLAYERCTLD) {
		if playback_status(conn, name).await.as_deref() == Some("Playing") {
			return Ok(name.clone());
		}
	}

	players
		.into_iter()
		.find(|name| name != PLAYERCTLD)
		.ok_or_else(|| anyhow::anyhow!("No MPRIS players found"))
}

async fn get_mpris_proxy() -> Result<Proxy<'static>> {
	let conn = session().await?;
	let player_name = find_active_player(conn).await?;
	player_proxy(conn, player_name).await
}

async fn call_mpris_method(method: &str) -> Result<()> {
	let proxy = get_mpris_proxy().await?;
	proxy.call_method(method, &()).await?;
	Ok(())
}

async fn cycle_repeat_mode() -> Result<()> {
	let proxy = get_mpris_proxy().await?;
	let current: String = proxy.get_property("LoopStatus").await?;
	let next = match current.as_str() {
		"None" => "Playlist",
		"Playlist" => "Track",
		"Track" => "None",
		_ => "None",
	};
	proxy.set_property("LoopStatus", next).await?;
	Ok(())
}

async fn toggle_shuffle() -> Result<()> {
	let proxy = get_mpris_proxy().await?;
	let shuffle: bool = proxy.get_property("Shuffle").await?;
	proxy.set_property("Shuffle", &(!shuffle)).await?;
	Ok(())
}

async fn seek(offset_microseconds: i64) -> Result<()> {
	let proxy = get_mpris_proxy().await?;
	proxy.call_method("Seek", &(offset_microseconds,)).await?;
	Ok(())
}

async fn change_volume(instance: &Instance, delta: f64) -> Result<()> {
	let proxy = get_mpris_proxy().await?;

	match proxy.get_property::<f64>("Volume").await {
		Err(zbus::Error::FDO(ref e)) if matches!(e.as_ref(), zbus::fdo::Error::NotSupported(_)) => {
			log::warn!(
				"Volume control not supported by the current MPRIS player: {}",
				e
			);
			let _ = instance.show_alert().await;
			return Ok(());
		}
		Err(e) => {
			log::warn!("Failed to get volume via MPRIS: {}", e);
			let _ = instance.show_alert().await;
			return Err(e.into());
		}
		Ok(current) => {
			let new = (current + delta).clamp(0.0, 1.0);

			if let Err(e) = proxy.set_property("Volume", &new).await {
				log::warn!("Failed to set volume via MPRIS: {}", e);
				let _ = instance.show_alert().await;
				return Err(e.into());
			}
		}
	}

	Ok(())
}

static ART_CACHE: tokio::sync::Mutex<Option<(String, String)>> =
	tokio::sync::Mutex::const_new(None);

async fn get_album_art(metadata: Option<&Value<'_>>) -> Option<String> {
	let url = metadata?
		.downcast_ref::<zvariant::Dict>()
		.and_then(|dict| dict.get::<str, str>("mpris:artUrl").ok().flatten())
		.map(|url| url.to_string())?;

	let mut cache = ART_CACHE.lock().await;
	if let Some((cached_url, data)) = cache.as_ref()
		&& *cached_url == url
	{
		return Some(data.clone());
	}
	let data = fetch_and_convert_to_data_url(&url).await.ok()?;
	*cache = Some((url, data.clone()));
	Some(data)
}

async fn update_play_pause(instance: &Instance, image: Option<String>) -> OpenActionResult<()> {
	instance.set_image(image, None).await
}

async fn update_repeat(instance: &Instance, loop_status: Option<&Value<'_>>) -> Result<()> {
	let state = match loop_status {
		Some(loop_status_value) => {
			match loop_status_value.downcast_ref::<str>().unwrap_or("None") {
				"None" => 0,
				"Playlist" => 1,
				"Track" => 2,
				_ => 0,
			}
		}
		_ => 0,
	};
	instance.set_state(state).await?;
	Ok(())
}

async fn update_shuffle(instance: &Instance, shuffle: Option<&Value<'_>>) -> Result<()> {
	let state = shuffle
		.and_then(|shuffle_value| shuffle_value.downcast_ref::<bool>().copied())
		.unwrap_or(false);
	instance.set_state(state as u16).await?;
	Ok(())
}

async fn update_all() {
	let proxy_result = get_mpris_proxy().await;
	let get_property = async |property: &str| match &proxy_result {
		Ok(proxy) => proxy.get_property(property).await.ok(),
		Err(_) => None,
	};
	for instance in visible_instances(PlayPauseAction::UUID).await {
		if let Err(error) = update_play_pause(
			&instance,
			get_album_art(get_property("Metadata").await.as_ref()).await,
		)
		.await
		{
			log::error!("Failed to update PlayPause: {}", error);
		}
	}
	for instance in visible_instances(RepeatAction::UUID).await {
		if let Err(error) =
			update_repeat(&instance, get_property("LoopStatus").await.as_ref()).await
		{
			log::error!("Failed to update Repeat: {}", error);
		}
	}
	for instance in visible_instances(ShuffleAction::UUID).await {
		if let Err(error) = update_shuffle(&instance, get_property("Shuffle").await.as_ref()).await
		{
			log::error!("Failed to update Shuffle: {}", error);
		}
	}
}

/// Refreshes every visible action whenever any player changes or appears/disappears,
/// so the actions follow the active player rather than the one found at startup.
async fn watch_players() {
	// A connection of its own: zbus holds back a connection's incoming messages
	// while one of its streams is full, so the method calls update_all() makes on
	// the shared connection would wait on this stream, which waits on them.
	let connection = &match Connection::session().await {
		Ok(conn) => conn,
		Err(error) => {
			log::error!("Failed to connect to DBus session: {}", error);
			return;
		}
	};

	let dbus_proxy = match DBusProxy::new(connection).await {
		Ok(proxy) => proxy,
		Err(error) => {
			log::error!("Failed to create DBus proxy: {}", error);
			return;
		}
	};

	let rules = [
		MatchRule::builder()
			.msg_type(MessageType::Signal)
			.interface("org.freedesktop.DBus.Properties")
			.and_then(|b| b.member("PropertiesChanged"))
			.and_then(|b| b.path("/org/mpris/MediaPlayer2"))
			.map(|b| b.build()),
		MatchRule::builder()
			.msg_type(MessageType::Signal)
			.interface("org.freedesktop.DBus")
			.and_then(|b| b.member("NameOwnerChanged"))
			.map(|b| b.build()),
	];
	for rule in rules {
		match rule {
			Ok(rule) => {
				if let Err(error) = dbus_proxy.add_match_rule(rule).await {
					log::error!("Failed to add match rule: {}", error);
				}
			}
			Err(error) => log::error!("Failed to build match rule: {}", error),
		}
	}

	let mut stream = MessageStream::from(connection);
	update_all().await;

	while let Some(msg_result) = stream.next().await {
		let msg = match msg_result {
			Ok(m) => m,
			Err(error) => {
				log::error!("Error receiving message: {}", error);
				continue;
			}
		};

		let header = match msg.header() {
			Ok(h) => h,
			Err(error) => {
				log::error!("Failed to get message header: {}", error);
				continue;
			}
		};

		let relevant = match header.member().ok().flatten().map(|m| m.as_str()) {
			Some("NameOwnerChanged") => msg
				.body::<(String, String, String)>()
				.is_ok_and(|(name, _, _)| name.starts_with(MPRIS_PREFIX)),
			Some("PropertiesChanged") => msg
				.body::<(String, HashMap<String, Value>, Vec<String>)>()
				.is_ok_and(|(interface, _, _)| interface == "org.mpris.MediaPlayer2.Player"),
			_ => false,
		};

		if relevant {
			update_all().await;
		}
	}
}

#[tokio::main]
async fn main() -> OpenActionResult<()> {
	if let Err(error) = simplelog::TermLogger::init(
		simplelog::LevelFilter::Debug,
		simplelog::Config::default(),
		simplelog::TerminalMode::Stdout,
		simplelog::ColorChoice::Never,
	) {
		eprintln!("Logger initialization failed: {}", error);
	}

	register_action(PlayPauseAction {}).await;
	register_action(StopAction {}).await;
	register_action(PreviousAction {}).await;
	register_action(NextAction {}).await;
	register_action(RepeatAction {}).await;
	register_action(ShuffleAction {}).await;
	register_action(SeekBackwardsAction {}).await;
	register_action(SeekForwardsAction {}).await;
	register_action(VolumeUpAction {}).await;
	register_action(VolumeDownAction {}).await;

	tokio::spawn(watch_players());

	run(std::env::args().collect()).await
}
