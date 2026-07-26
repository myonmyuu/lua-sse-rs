#![feature(str_as_str)]

use std::{format, println, sync::{Arc, OnceLock}, time, vec};

use anyhow::{anyhow, bail};
use futures::{channel::mpsc::{UnboundedReceiver, unbounded}, stream::FusedStream};
use futures_util::StreamExt;
use reqwest::{header::COOKIE, *};
use reqwest_eventsource::*;
use mlua::prelude::*;
use tokio::{runtime::Runtime};

pub struct SSELuaData {
	event_receiver:	UnboundedReceiver<anyhow::Result<eventsource_stream::Event>>,
}

impl LuaUserData for SSELuaData {}

static RUNTIME: OnceLock<Arc<Runtime>> = OnceLock::new();

fn get_tokio_runtime() -> &'static Arc<Runtime> {
    RUNTIME.get_or_init(|| {
        Arc::new(
            tokio::runtime::Builder::new_multi_thread()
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
	exports.set("sse_check", lua.create_function(channel_is_valid_l)?)?;

	Ok(exports)
}

fn channel_is_valid_l(
	_lua: &Lua,
	data: LuaAnyUserData
) -> LuaResult<bool> {
	let data = data.borrow::<SSELuaData>()?;
	Ok(!data.event_receiver.is_terminated())
}

fn read_sse_events_l(
	_lua: &Lua,
	(data, fun):	(LuaAnyUserData, LuaFunction)
) -> LuaResult<()> {
	let mut data = data.borrow_mut::<SSELuaData>()?;

	while let Ok(Ok(event)) = data.event_receiver.try_recv() {
		fun.call((event.event, event.data))?
	}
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
	) = unbounded();

	let runtime = get_tokio_runtime();
	let _join_handle = runtime.spawn(async move {
		while let Some(event) = source.next().await {
			match event {
				Ok(Event::Open) => {
					println!("SSE connection opened");
				},
				Ok(Event::Message(message)) => {
					let _ = send.unbounded_send(Ok(message));
				},
				Err(err) => {
					println!("SSE error: '{err}'");
					source.close();
					let _ = send.unbounded_send(Err(anyhow::anyhow!("sse error {err}")));
					send.close_channel();
				}
			}
			std::thread::sleep(time::Duration::from_millis(10));
		}
	});

	Ok((SSELuaData { event_receiver, },))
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