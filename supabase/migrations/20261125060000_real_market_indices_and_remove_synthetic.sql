-- Index levels use PTS (points), never USD/VND conversion.
UPDATE public.market_assets
SET currency='PTS', data_source='kbs', provider_symbol=symbol, updated_at=now()
WHERE symbol IN ('VN30','VNINDEX');
UPDATE public.market_assets SET currency='PTS', updated_at=now() WHERE symbol='NASDAQ';

-- Retain catalog identity for historical references, but remove synthetic quotes.
UPDATE public.market_assets SET is_active=false, updated_at=now()
WHERE symbol='VNRE' OR data_source IN ('simulation','simulated_index','mock','seed','synthetic');
DELETE FROM public.latest_prices
WHERE source IN ('simulation','simulated_index','mock','seed','synthetic') OR symbol='VNRE';
DELETE FROM public.market_prices
WHERE source IN ('simulation','simulated_index','mock','seed','synthetic')
   OR asset_id IN (SELECT asset_id FROM public.market_assets WHERE symbol='VNRE');
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='public.market_prices'::regclass AND conname='market_prices_real_sources') THEN
    ALTER TABLE public.market_prices ADD CONSTRAINT market_prices_real_sources
      CHECK (source NOT IN ('simulation','simulated_index','mock','seed','synthetic'));
  END IF;
END $$;
