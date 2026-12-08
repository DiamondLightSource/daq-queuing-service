import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from typing import NoReturn

from blueapi.client import BlueapiRestClient
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.param_functions import Depends
from fastapi.params import Depends as DependsType

from daq_queuing_service.api.api import protected_routes, public_routes
from daq_queuing_service.api.errors import register_exception_handlers
from daq_queuing_service.app.authentication import (
    build_access_token_check,
    build_get_current_user,
)
from daq_queuing_service.app.authorisation import (
    build_ensure_current_user_is_in_whitelist,
)
from daq_queuing_service.broadcaster import Broadcaster
from daq_queuing_service.external_interaction.blueapi.blueapi_adapter import (
    BlueapiClientAdapter,
)
from daq_queuing_service.external_interaction.blueapi.token_source import UDCTokenSource
from daq_queuing_service.external_interaction.runtime_estimator.client import (
    RuntimeEstimatorClient,
)
from daq_queuing_service.log import LOGGER
from daq_queuing_service.plugins.converter import get_converter
from daq_queuing_service.task_queue.queue import QUEUE_EVENTS, TaskQueue
from daq_queuing_service.worker.worker import QueueWorker

from .config import AppConfig

# pyright: reportUnusedFunction=false


def create_app(config: AppConfig, dev: bool = False) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        worker_task = asyncio.create_task(app.state.worker.run_loop())
        app.state.worker_task = worker_task

        def log_task_exception(task: asyncio.Task[NoReturn]):
            try:
                exc = task.exception()
                if exc:
                    logging.error("Worker crashed", exc_info=exc)
            except asyncio.CancelledError:
                pass

        worker_task.add_done_callback(log_task_exception)
        try:
            yield
        finally:
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)

    broadcaster: Broadcaster[QUEUE_EVENTS] = Broadcaster()

    converter_path = config.converter.path
    converter_name = config.converter.name
    converter = get_converter(converter_path, converter_name)

    app = FastAPI(lifespan=lifespan)

    @app.middleware("http")
    async def debug_access_log(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ):
        response = await call_next(request)
        LOGGER.debug(
            "%s %s -> %s",
            request.method,
            request.url.path,
            response.status_code,
        )
        return response

    if dev:  # Allows local client/UI through CORS
        app.add_middleware(
            CORSMiddleware,
            allow_origin_regex=r"http://(localhost|127\.0\.0\.1):\d+",
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )

    dependencies: list[DependsType] = []
    whitelist_check = None
    if config.oidc:
        validate_token = build_access_token_check(config.oidc)
        get_current_user = build_get_current_user(validate_token)

        app.swagger_ui_init_oauth = {
            "clientId": "NOT_SUPPORTED",
        }

        whitelist_check = build_ensure_current_user_is_in_whitelist(
            config.authorisation_whitelist, get_current_user
        )

        dependencies.append(Depends(get_current_user))
        dependencies.append(Depends(whitelist_check))

    token_source = UDCTokenSource()

    #  Waiting on https://github.com/DiamondLightSource/blueapi/pull/1553
    blueapi_client = BlueapiRestClient(config.blueapi.api, token_source)  # type: ignore
    blueapi_client_adapter = BlueapiClientAdapter(blueapi_client)

    runtime_client = (
        RuntimeEstimatorClient(config.runtime_estimation.url, token_source)
        if config.runtime_estimation and config.runtime_estimation.enabled
        else None
    )

    app.state.queue = TaskQueue(
        converter, broadcaster, runtime_client, config.instrument
    )

    app.state.worker = QueueWorker(
        queue=app.state.queue,
        blueapi_client=blueapi_client_adapter,
    )

    register_exception_handlers(app)
    app.include_router(public_routes(app.state.queue))
    app.include_router(
        protected_routes(app.state.queue, broadcaster, config, converter),
        dependencies=dependencies,
    )

    return app
