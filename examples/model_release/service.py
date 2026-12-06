"""Serve one trained release of the public digits classifier."""

import os
from contextlib import asynccontextmanager
from typing import Annotated

import numpy as np
from fastapi import FastAPI
from pydantic import BaseModel, Field
from replay import fit_model, split_digits


@asynccontextmanager
async def lifespan(app):
    version = os.environ.get("MODEL_VERSION", "knn")
    train, holdout, labels, _ = split_digits()
    predict = fit_model(version, train, labels)
    predict(holdout[:1])
    app.state.release = (version, predict)
    yield


app = FastAPI(lifespan=lifespan)
Pixel = Annotated[int, Field(strict=True, ge=0, le=16)]


class PredictionRequest(BaseModel):
    pixels: Annotated[list[Pixel], Field(min_length=64, max_length=64)]


@app.get("/ready")
def ready():
    return {"version": app.state.release[0]}


@app.post("/predict")
def classify(request: PredictionRequest):
    version, predict = app.state.release
    return {"version": version, "digit": int(predict(np.asarray([request.pixels]))[0])}
