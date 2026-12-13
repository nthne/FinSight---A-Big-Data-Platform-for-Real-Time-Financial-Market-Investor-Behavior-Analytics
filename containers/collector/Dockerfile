FROM node:22.23.0-bookworm-slim
ENV NODE_ENV=production \
    MARKET_COLLECTOR_STATE_DIR=/app/state
WORKDIR /app
COPY containers/collector/package.json containers/collector/package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts \
    && mkdir -p /app/state \
    && chown node:node /app/state
COPY ingestion/collectors ingestion/collectors
COPY ingestion/producers/app_event_producer.ts ingestion/producers/app_event_producer.ts
COPY src/lib/market-currency.ts src/lib/market-currency.ts
COPY supabase/functions/market-refresh/market-policy.ts supabase/functions/market-refresh/market-policy.ts
COPY src/integrations/supabase/types.ts src/integrations/supabase/types.ts
USER node
CMD ["node", "--experimental-strip-types", "ingestion/collectors/market_worker.ts"]
