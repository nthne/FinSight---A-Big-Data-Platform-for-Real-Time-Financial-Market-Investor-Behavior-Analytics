import type { SupabaseClient } from "@supabase/supabase-js";
import type { Database } from "../../src/integrations/supabase/types.ts";
import { CollectionError, type MarketAsset, type MarketStore } from "./market_collection.ts";

export function supabaseMarketStore(client: SupabaseClient<Database>): MarketStore {
  return {
    async loadAssets() {
      const { data, error } = await client.from("market_assets")
        .select("asset_id, symbol, asset_type, currency, provider_symbol, data_source").eq("is_active", true);
      if (error) throw new CollectionError("ASSET_STORE_READ_FAILED");
      return (data ?? []) as MarketAsset[];
    },
    async savePrices(rows) {
      if (!rows.length) return;
      const { error } = await client.from("market_prices").upsert(rows, { onConflict: "asset_id,timestamp,source", ignoreDuplicates: true });
      if (error) throw new CollectionError("PRICE_STORE_WRITE_FAILED");
    },
  };
}
