#![feature(str_as_str)]

use std::{format, println, sync::{Arc, OnceLock}, vec};

use anyhow::{anyhow, bail};
use futures_util::StreamExt;
use reqwest::{header::COOKIE, *};
use reqwest_eventsource::*;
use mlua::prelude::*;
use tokio::{runtime::Runtime, sync::mpsc::{UnboundedReceiver, unbounded_channel}};

pub struct SSELuaData {
	event_receiver:	UnboundedReceiver<anyhow::Result<eventsource_stream::Event>>,
	log_receiver:	UnboundedReceiver<String>,
}

impl LuaUserData for SSELuaData {}

static RUNTIME: OnceLock<Arc<Runtime>> = OnceLock::new();

fn get_tokio_runtime() -> &'static Arc<Runtime> {
    RUNTIME.get_or_init(|| {
        Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to create Tokio runtime"),
        )
    })
}

#[mlua::lua_module]
fn sse(lua: &Lua) -> LuaResult<LuaTable> {
	let exports = lua.create_table()?;

	exports.set("sse_read", lua.create_function(read_sse_events_l)?)?;
	exports.set("sse_connect", lua.create_function(connect_sse_l)?)?;

	Ok(exports)
}

fn read_sse_events_l(
	_lua: &Lua,
	(data, fun):	(LuaAnyUserData, LuaFunction)
) -> LuaResult<()> {
	println!("querying messages");
	let mut data = data.borrow_mut::<SSELuaData>()?;
	while let Ok(log) = data.log_receiver.try_recv() {
		println!("{log}");
	}
	while let Ok(Ok(event)) = data.event_receiver.try_recv() {
		fun.call((event.event, event.data))?
	}
	println!("done");
	Ok(())
}

fn connect_sse_l(
	_lua: &Lua,
	(
		url,
		headers,
		method
	): (String, LuaTable, Option<String>)
) -> LuaResult<(SSELuaData,)> {
	let mut source = connect_event_source(&url, headers, method.as_deref())?;
	let (
		send,
		event_receiver
	) = unbounded_channel();
	let (
		log_send,
		log_receiver
	) = unbounded_channel();

	get_tokio_runtime().spawn(async move {
		println!("asdasd");
		while let Some(event) = source.next().await {
			match event {
				Ok(Event::Open) => {
					println!("SSE connection opened");
					let _ = log_send.send("SSE connection opened".to_string());
				},
				Ok(Event::Message(message)) => {
					let _ = send.send(Ok(message));
				},
				Err(err) => {
					println!("SSE error: '{err}'");
					let _ = log_send.send(format!("SSE error: '{err}'"));
					source.close();
					let _ = send.send(Err(anyhow::anyhow!("sse error {err}")));
				}
			}
		}
	});

	Ok((SSELuaData { event_receiver, log_receiver },))
}

fn connect_event_source(url: &str, headers: LuaTable, method: Option<&str>) -> anyhow::Result<EventSource> {
	let client = Client::builder()
		.build()?
	;

	let mut req_builder = client.request(
		method.map_or(Method::GET, |s| Method::try_from(s).unwrap_or(Method::GET)),
		url.to_string().clone()
	);
	for pair in headers.pairs::<LuaValue, LuaValue>() {
		let Ok((LuaValue::String(key), value)) = pair else {
			continue;
		};
		req_builder = req_builder.header(
			key.to_str()?.as_str(),
			value.as_string()
				.ok_or_else(||anyhow::anyhow!("unable to stringify lua header value"))?
				.to_str()?
				.as_str()
		);
	}

	// let mut cookie_parts = vec![];
	// for pair in cookies.pairs::<LuaValue, LuaValue>() {
	// 	let Ok((LuaValue::String(key), value)) = pair else {
	// 		continue;
	// 	};
	// 	cookie_parts.push(format!("{}={}", key.to_str()?, value.as_string()
	// 		.ok_or_else(||anyhow::anyhow!("unable to stringify lua header value"))?
	// 		.to_str()?
	// 	));
	// }
	// req_builder = req_builder.header(COOKIE, cookie_parts.join(";"));
	let source = EventSource::new(req_builder)?;
	Ok(source)
}