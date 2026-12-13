import "@tanstack/react-start";
import { createFileRoute } from "@tanstack/react-router";
import { createClient } from "@supabase/supabase-js";
import type { Database } from "@/integrations/supabase/types";
import { collectMarketData, errorCode } from "../../../../ingestion/collectors/market_collection.ts";
import { supabaseMarketStore } from "../../../../ingestion/collectors/supabase_market_store.ts";
import { MARKET_FX_REFERENCE } from "../../../../supabase/functions/market-refresh/market-policy.ts";

// Manual refresh remains authenticated. The Docker collector owns the schedule.
export const Route = createFileRoute("/api/market/refresh")({
  server: {
    handlers: {
      POST: async ({ request }: { request: Request }) => {
        if (!(await hasValidUser(request))) return new Response("Unauthorized", { status: 401 });
        try {
          const { supabaseAdmin } = await import("@/integrations/supabase/client.server");
          const result = await collectMarketData(supabaseMarketStore(supabaseAdmin), {
            usdVndRate: MARKET_FX_REFERENCE.rate,
            alphaVantageKey: process.env.ALPHA_VANTAGE_API_KEY,
            gatewayUrl: process.env.INGESTION_GATEWAY_URL,
            gatewayToken: process.env.INGESTION_GATEWAY_TOKEN,
          });
          return Response.json(result, { status: result.ok ? 200 : 502 });
        } catch (error) {
          return Response.json({ ok: false, error: errorCode(error) }, { status: 502 });
        }
      },
    },
  },
});

async function hasValidUser(request: Request): Promise<boolean> {
  const authorization = request.headers.get("authorization");
  const supabaseUrl = process.env.SUPABASE_URL;
  const publishableKey = process.env.SUPABASE_PUBLISHABLE_KEY;
  if (!authorization?.startsWith("Bearer ") || !supabaseUrl || !publishableKey) return false;
  const token = authorization.slice("Bearer ".length).trim();
  if (!token) return false;
  const client = createClient<Database>(supabaseUrl, publishableKey, {
    global: { headers: { Authorization: `Bearer ${token}` } },
    auth: { persistSession: false, autoRefreshToken: false },
  });
  const { data, error } = await client.auth.getClaims(token);
  return !error && Boolean(data?.claims?.sub);
}
