"""
FastAPI read-only console server + background Discord Webhook tailer + SSE live stream.
Also serves the built React+TypeScript static bundle (`web-console/dist`) if present.
"""
from __future__ import annotations

import asyncio
import json
import logging
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

from dotenv import load_dotenv
from fastapi import Body, FastAPI, Header, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from config import ConsoleConfig
from control_bridge import OperatorControlBridge
from discord_notifier import COLOR_BLUE, DiscordNotifier
from store import ConsoleStore, SseHub

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("console_server")


def create_app(cfg: ConsoleConfig | None = None) -> FastAPI:
    load_dotenv(Path(__file__).resolve().parent / ".env")
    config = cfg or ConsoleConfig.from_env()
    notifier = DiscordNotifier(
        trades_webhook_url=config.trades_webhook_url,
        alerts_webhook_url=config.alerts_webhook_url,
        alert_mention=config.alert_mention,
        alert_cooldown_s=config.alert_cooldown_s,
    )
    sse = SseHub()
    store = ConsoleStore(config, notifier, sse)
    policy: dict = {}
    if config.operator_policy_json:
        try:
            policy = json.loads(config.operator_policy_json)
        except Exception as exc:
            log.warning("Failed to parse OPERATOR_POLICY_JSON: %s", exc)
    token_to_operator: dict[str, str] = {}
    if config.operator_tokens_json:
        try:
            raw_toks = json.loads(config.operator_tokens_json)
            if isinstance(raw_toks, dict):
                token_to_operator = {str(k): str(v) for k, v in raw_toks.items()}
        except Exception as exc:
            log.warning("Failed to parse OPERATOR_TOKENS_JSON: %s", exc)

    executor = None
    if config.control_bridge_url:
        bridge_url = config.control_bridge_url
        bridge_token = config.control_bridge_token
        timeout_s = config.control_timeout_s

        def _post_to_rust(req_payload: dict) -> dict:
            data = json.dumps(req_payload).encode("utf-8")
            headers = {"Content-Type": "application/json"}
            if bridge_token:
                headers["Authorization"] = f"Bearer {bridge_token}"
            http_req = urllib.request.Request(bridge_url, data=data, headers=headers, method="POST")
            try:
                with urllib.request.urlopen(http_req, timeout=timeout_s) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="replace")
                try:
                    return json.loads(body)
                except Exception:
                    return {"status": "failed", "detail": f"rust_http_{exc.code}:{body}"}

        async def _rust_http_executor(req_payload: dict) -> dict:
            return await asyncio.to_thread(_post_to_rust, req_payload)

        executor = _rust_http_executor

    controls = OperatorControlBridge(
        trading_core_db_path=config.trading_core_db_path,
        sse=sse,
        policy=policy,
        token_to_operator=token_to_operator,
        require_auth=True,
        executor=executor,
        timeout_s=config.control_timeout_s,
    )

    async def _tail_loop() -> None:
        # Initial silent catch-up if cursor file does not exist yet so we don't spam history on first boot
        if not config.cursor_file.exists():
            await store.poll_once(notify=False)
        while True:
            try:
                await store.poll_once(notify=True)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.warning("Tail poll error: %s", exc)
            await asyncio.sleep(config.poll_interval_s)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        task = asyncio.create_task(_tail_loop(), name="console-tailer")
        log.info(
            "Console API started on http://%s:%d | trades_wh=%s alerts_wh=%s",
            config.host,
            config.port,
            bool(notifier.resolve_url("trades")),
            bool(notifier.resolve_url("alerts")),
        )
        try:
            yield
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            await notifier.close()

    app = FastAPI(title="MonsoonQuant Console API", lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:5173", "http://127.0.0.1:5173", "http://localhost:8787", "http://127.0.0.1:8787"],
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )
    app.state.store = store
    app.state.notifier = notifier
    app.state.sse = sse
    app.state.controls = controls

    @app.get("/api/overview")
    def api_overview():
        return store.get_overview()

    @app.get("/api/arb/overview")
    def api_arb_overview():
        return store.get_arb_overview()

    @app.get("/api/arb/strategies/{strategy_id}/trace")
    def api_arb_strategy_trace(
        strategy_id: str,
        pair_id: str = Query(""),
        environment: str = Query(""),
        currency: str = Query(""),
        limit: int = Query(200, ge=1, le=500),
    ):
        return store.get_strategy_trace(
            strategy_id,
            pair_id=pair_id,
            environment=environment,
            currency=currency,
            limit=limit,
        )

    @app.get("/api/arb/vouchers")
    def api_arb_vouchers(
        strategy_instance_id: str = Query(""),
        pair_id: str = Query(""),
        venue: str = Query(""),
        limit: int = Query(200, ge=1, le=500),
    ):
        return store.get_fills_and_vouchers(
            strategy_instance_id=strategy_instance_id,
            pair_id=pair_id,
            venue=venue,
            limit=limit,
        )

    @app.get("/api/arb/controls")
    def api_arb_controls(limit: int = Query(100, ge=1, le=300)):
        ov = store.get_arb_overview()
        return {
            "control_state": ov["control_state"],
            "receipts": controls.list_receipts(limit=limit),
        }

    @app.get("/api/arb/controls/{request_id}")
    def api_arb_control_status(request_id: str):
        rec = controls.get_receipt(request_id)
        if rec is None:
            return JSONResponse({"error": "not_found", "request_id": request_id}, status_code=404)
        return rec

    @app.post("/api/arb/controls")
    async def api_arb_control_submit(
        payload: dict = Body(...),
        authorization: str | None = Header(default=None),
    ):
        rec = await controls.submit(payload, auth_header=authorization)
        return JSONResponse(rec.to_dict(), status_code=rec.http_status)

    @app.get("/api/trades")
    def api_trades(
        limit: int = Query(100, ge=1, le=500),
        strategy: str = Query(""),
        symbol: str = Query(""),
    ):
        return {"trades": store.get_trades(limit=limit, strategy=strategy, symbol=symbol)}

    @app.get("/api/markout")
    def api_markout():
        return store.get_markout_and_equity()

    @app.get("/api/alerts")
    def api_alerts(limit: int = Query(100, ge=1, le=300)):
        return store.get_alerts(limit=limit)

    @app.post("/api/webhook/test")
    async def api_webhook_test(channel: str = Query("alerts", pattern="^(trades|alerts)$")):
        rec = await notifier.send_embed(
            channel=channel,
            title=f"MonsoonQuant Test Notification ({channel})",
            description="Discord Webhook connectivity verified from MonsoonQuant Console.",
            color=COLOR_BLUE,
            severity="INFO",
            mention=(channel == "alerts"),
        )
        return {"delivery": rec.__dict__}

    @app.get("/api/stream")
    async def api_stream():
        q = sse.subscribe()

        async def _gen() -> AsyncIterator[str]:
            try:
                hello_payload = {
                    "overview": store.get_overview(),
                    "arb_overview": store.get_arb_overview(),
                    "controls": controls.list_receipts(limit=50),
                }
                yield f"event: hello\ndata: {json.dumps(hello_payload)}\n\n"
                while True:
                    try:
                        msg = await asyncio.wait_for(q.get(), timeout=15.0)
                        yield f"event: {msg['type']}\ndata: {json.dumps(msg)}\n\n"
                    except asyncio.TimeoutError:
                        yield f"event: heartbeat\ndata: {json.dumps({'ts_ms': store.get_arb_overview()['ts_ms']})}\n\n"
            finally:
                sse.unsubscribe(q)

        return StreamingResponse(_gen(), media_type="text/event-stream")

    if config.web_dist_dir.exists() and (config.web_dist_dir / "index.html").exists():
        app.mount("/", StaticFiles(directory=str(config.web_dist_dir), html=True), name="static")

    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn

    cfg = ConsoleConfig.from_env()
    uvicorn.run("server:app", host=cfg.host, port=cfg.port, reload=False)
