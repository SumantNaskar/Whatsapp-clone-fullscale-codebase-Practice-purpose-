"""Follows one action of a user through every process it passes.

A trace is a tree of spans, and each span is one piece of work with a start and an end. Within a process the
OpenTelemetry library knows which span is the current one. Between processes it can't, so we pass the current
span on ourselves, as a short text called traceparent (a W3C standard):

    gateway -> outbox row (a column) -> relay -> Kafka (a header) -> consumer -> Redis (a field) -> gateway

Only the gateway begins traces, for something a user sent. All other places continue one or do nothing, so
background work such as polling doesn't fill Jaeger with traces that nobody asked for.

Spans hold ids, never what a message says: far more people may look at traces than at chats.
"""
from contextlib import contextmanager
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from app.config import TRACE_RATIO, TRACES_URL

_w3c = TraceContextTextMapPropagator()

def start(service:str):
    """Send this process's spans to Jaeger. Without this call, or without TRACES_URL, the rest of this file does nothing."""
    if not TRACES_URL:
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
    # The gateway decides whether to record a trace, and that decision travels along. If each process rolled
    # its own dice, most traces would have holes
    provider = TracerProvider(resource=Resource({"service.name": service}), sampler=ParentBased(TraceIdRatioBased(TRACE_RATIO)))
    # In the background and in batches. If Jaeger is down spans are dropped, and messages aren't held up
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(TRACES_URL), schedule_delay_millis=1000))
    trace.set_tracer_provider(provider)

def _tracer():
    return trace.get_tracer("whatsapp")

def current():
    """The current span as text, for handing to another process. None if there isn't one."""
    carrier = {}
    _w3c.inject(carrier)
    return carrier.get("traceparent")

def trace_id():
    context = trace.get_current_span().get_span_context()
    return trace.format_trace_id(context.trace_id) if context.is_valid else None

def id_of(traceparent:str):
    """The trace id in a traceparent, for logging about work whose span isn't open."""
    return traceparent.split("-")[1] if traceparent else None

def begin(name:str, **attributes):
    """A new trace, for something a user did. Use it as "with begin(...):"."""
    # An empty context, so it never becomes part of a trace that happens to be going on
    return _tracer().start_as_current_span(name, Context(), kind=SpanKind.SERVER, attributes=attributes)

def note(**attributes):
    """Add something to the current span that wasn't known when it began."""
    trace.get_current_span().set_attributes(attributes)

@contextmanager
def step(name:str, **attributes):
    """A part of the current span. Nothing if there isn't one."""
    if not trace.get_current_span().get_span_context().is_valid:
        yield
        return
    with _tracer().start_as_current_span(name, attributes=attributes):
        yield

@contextmanager
def resume(traceparent:str, name:str, **attributes):
    """Continue a trace that another process handed over. Nothing if it handed over none."""
    if not traceparent:
        yield
        return
    with _tracer().start_as_current_span(
            name, _w3c.extract({"traceparent": traceparent}), kind=SpanKind.CONSUMER, attributes=attributes):
        yield
