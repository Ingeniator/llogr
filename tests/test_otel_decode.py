"""OTLP/HTTP body decoding: protobuf or JSON, optionally gzip/deflate-compressed.
A body that can't be decoded gets 400/415, never 500."""

import gzip
import zlib

from fastapi.testclient import TestClient
from google.protobuf import json_format
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from llogr.main import app
from tests.test_otel_routing import _basic, _export, ingest_mock  # noqa: F401  (fixture)

_URL = "/api/public/otel/v1/traces"
_PROTO = "application/x-protobuf"


def _post(body: bytes, content_type: str = _PROTO, encoding: str | None = None):
    headers = {**_basic("lf-pk-user"), "Content-Type": content_type}
    if encoding:
        headers["Content-Encoding"] = encoding
    return TestClient(app).post(_URL, content=body, headers=headers)


def _spans_ingested(ingest) -> int:
    return sum(len(call.args[0]) for call in ingest.call_args_list)


def test_plain_protobuf(ingest_mock) -> None:
    r = _post(_export(None, None))
    assert r.status_code == 200
    assert _spans_ingested(ingest_mock) == 2


def test_gzip_protobuf(ingest_mock) -> None:
    r = _post(gzip.compress(_export(None, None)), encoding="gzip")
    assert r.status_code == 200
    assert _spans_ingested(ingest_mock) == 2


def test_deflate_protobuf(ingest_mock) -> None:
    r = _post(zlib.compress(_export(None)), encoding="deflate")
    assert r.status_code == 200
    assert _spans_ingested(ingest_mock) == 1


def test_gzip_body_without_encoding_header(ingest_mock) -> None:
    r = _post(gzip.compress(_export(None)))
    assert r.status_code == 200
    assert _spans_ingested(ingest_mock) == 1


def test_json_body_gets_json_response(ingest_mock) -> None:
    req = ExportTraceServiceRequest()
    req.ParseFromString(_export(None, None))
    r = _post(json_format.MessageToJson(req).encode(), content_type="application/json")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("application/json")
    assert _spans_ingested(ingest_mock) == 2


def test_gzip_json(ingest_mock) -> None:
    req = ExportTraceServiceRequest()
    req.ParseFromString(_export(None))
    body = gzip.compress(json_format.MessageToJson(req).encode())
    r = _post(body, content_type="application/json; charset=utf-8", encoding="gzip")
    assert r.status_code == 200
    assert _spans_ingested(ingest_mock) == 1


def test_corrupt_protobuf_is_400(ingest_mock) -> None:
    r = _post(b"\xff\xff\xff\xff not protobuf")
    assert r.status_code == 400
    ingest_mock.assert_not_called()


def test_corrupt_gzip_is_400(ingest_mock) -> None:
    r = _post(b"\x1f\x8b broken", encoding="gzip")
    assert r.status_code == 400
    ingest_mock.assert_not_called()


def test_corrupt_json_is_400(ingest_mock) -> None:
    r = _post(b"{not json", content_type="application/json")
    assert r.status_code == 400
    ingest_mock.assert_not_called()


def test_unsupported_encoding_is_415(ingest_mock) -> None:
    r = _post(_export(None), encoding="br")
    assert r.status_code == 415
    ingest_mock.assert_not_called()
