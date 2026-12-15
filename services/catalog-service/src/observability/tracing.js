// OpenTelemetry tracing. Loaded first by src/index.js, before express, mongodb and graphql are
// required, so the instrumentations can patch them. Spans go to Jaeger over OTLP/HTTP.
// Off when OTEL_EXPORTER_OTLP_ENDPOINT is not set (unit tests, runs without Jaeger).
if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT) {
  const { NodeSDK } = require('@opentelemetry/sdk-node');
  const { BatchSpanProcessor } = require('@opentelemetry/sdk-trace');
  const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-http');
  const { HttpInstrumentation } = require('@opentelemetry/instrumentation-http');
  const { ExpressInstrumentation } = require('@opentelemetry/instrumentation-express');
  const { UndiciInstrumentation } = require('@opentelemetry/instrumentation-undici');
  const { MongoDBInstrumentation } = require('@opentelemetry/instrumentation-mongodb');
  const { GraphQLInstrumentation } = require('@opentelemetry/instrumentation-graphql');

  const sdk = new NodeSDK({
    serviceName: process.env.OTEL_SERVICE_NAME || require('../../package.json').name,
    spanProcessors: [new BatchSpanProcessor({ exporter: new OTLPTraceExporter() })],
    instrumentations: [
      // health checks and Prometheus scrapes would hide the real traffic
      new HttpInstrumentation({ ignoreIncomingRequestHook: (req) => /^\/(health|metrics)/.test(req.url) }),
      new ExpressInstrumentation({ ignoreLayersType: ['middleware'] }), // keep routes and handlers only
      new UndiciInstrumentation(),
      // only queries made while handling a request: the outbox relay polls every second
      new MongoDBInstrumentation({ requireParentSpan: true }),
      new GraphQLInstrumentation({ mergeItems: true, ignoreTrivialResolveSpans: true }),
    ],
  });
  sdk.start();
  process.once('SIGTERM', () => sdk.shutdown().catch(() => {}));
}
