"""Markly model inference service."""

from contextlib import asynccontextmanager

import pandas as pd
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from api.inference import is_uncertain, post_features
from api.model_registry import LOADERS, LoadedModel, load_model
from api.schemas import (
    AudienceRequest,
    AudienceResponse,
    AudienceResult,
    HealthResponse,
    ModelInfo,
    PostModelVersions,
    PostResult,
    PostsRequest,
    PostsResponse,
)
from api.telemetry import Telemetry, log

AUDIENCE = "target_audience"
ENGAGEMENT = "engagement"
SHARE_MOTIVE = "share_motive"


def require_model(request: Request, name: str) -> LoadedModel:
    model = request.app.state.models.get(name)
    if model is None:
        raise HTTPException(status_code=503, detail=f"Model unavailable: {name}")
    return model


def create_app() -> FastAPI:
    telemetry = Telemetry()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        models: dict[str, LoadedModel] = {}
        for name, loader in LOADERS.items():
            try:
                model = load_model(name, loader)
            except Exception as error:  # noqa: BLE001 - keep other models up on a load failure
                log("model_load_failed", model=name, error=type(error).__name__)
            else:
                models[name] = model
                telemetry.scores.labels(name, model.version)
                log("model_loaded", model=name, version=model.version)
        app.state.models = models
        yield

    app = FastAPI(title="Markly ml-service", lifespan=lifespan)
    app.middleware("http")(telemetry.observe_request)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request: Request, exc: RequestValidationError):
        # Exclude input values, including text and non-JSON NaN/Infinity.
        errors = [
            {key: error[key] for key in ("type", "loc", "msg")} for error in exc.errors()
        ]
        return JSONResponse(status_code=422, content={"detail": errors})

    @app.get("/health")
    def health(request: Request) -> HealthResponse:
        for name in LOADERS:
            require_model(request, name)
        return HealthResponse(status="ok")

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(generate_latest(telemetry.registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/v1/models")
    def models(request: Request) -> list[ModelInfo]:
        return [
            ModelInfo(
                name=name, version=model.version, trained_at=model.trained_at, metrics=model.metrics,
            )
            for name in LOADERS
            for model in (require_model(request, name),)
        ]

    @app.post("/v1/target-audience/predict")
    def predict_audience(body: AudienceRequest, request: Request) -> AudienceResponse:
        model = require_model(request, AUDIENCE)
        tau = model.uncertain_tau
        assert tau is not None  # The registry requires it for target_audience.
        predictions = [model.predictor.predict(title=community.text) for community in body.items]
        items = []
        for community, prediction in zip(body.items, predictions, strict=True):
            score = prediction["score"]
            items.append(AudienceResult(
                id=community.id, score=score, label=prediction["prediction"],
                uncertain=is_uncertain(score, tau),
            ))
            telemetry.scores.labels(AUDIENCE, model.version).observe(score)
            log("community_scored", id=community.id, text_length=len(community.text))
        return AudienceResponse(model=AUDIENCE, version=model.version, items=items)

    @app.post("/v1/posts/score")
    def score_posts(body: PostsRequest, request: Request) -> PostsResponse:
        engagement = require_model(request, ENGAGEMENT)
        share_motive = require_model(request, SHARE_MOTIVE)
        features = pd.DataFrame(post_features(post) for post in body.items)
        engagement_scores = engagement.predictor.predict_proba(features)
        share_scores = share_motive.predictor.predict_proba(features)

        items = []
        for post, eng_score, share_score in zip(
            body.items, engagement_scores, share_scores, strict=True,
        ):
            items.append(PostResult(
                id=post.id, engagement=float(eng_score), share_motive=float(share_score),
            ))
            telemetry.scores.labels(ENGAGEMENT, engagement.version).observe(eng_score)
            telemetry.scores.labels(SHARE_MOTIVE, share_motive.version).observe(share_score)
            log("post_scored", id=post.id, text_length=len(post.text))
        return PostsResponse(
            items=items,
            versions=PostModelVersions(engagement=engagement.version, share_motive=share_motive.version),
        )

    return app


app = create_app()
