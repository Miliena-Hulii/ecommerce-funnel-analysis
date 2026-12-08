-- funnel.csv для Tableau: воронки Observed / Ordered, 1 рядок = 1 крок, ті самі колонки зрізів.
-- Структура: таблиця сесій (sql/ga4_sessions.sql без змін) -> агрегація як у Python.

WITH ga4_sessions AS (
  -- GA4 sample ecommerce -> таблиця сесій. 1 рядок = 1 сесія.
  -- Запит лише читає дані (нічого не створює і не записує).
  -- Його можна зберегти в BigQuery як saved query: він відтворює всі поля дашборду.
  -- Сесія = stream_id + user_pseudo_id + ga_session_id.
  -- Замовлення = stream_id + user_pseudo_id + transaction_id (дублі прибрано).
  WITH

  -- 1. Події за період. Параметри з event_params розгортаємо в звичайні колонки.
  extracted AS (
    SELECT
      e.event_date, e.event_timestamp, e.event_name, e.stream_id,
      NULLIF(TRIM(e.user_pseudo_id), '') AS user_pseudo_id,
      e.device.category AS device_category,
      e.device.language AS device_language,
      e.device.operating_system AS operating_system,
      e.geo.country AS country,
      e.ecommerce.transaction_id AS transaction_id_raw,
      SAFE_CAST(e.ecommerce.purchase_revenue_in_usd AS NUMERIC) AS revenue_usd,
      -- "відбиток" події: стабільний порядок, якщо дві події мають однаковий час
      TO_HEX(SHA256(TO_JSON_STRING(e))) AS event_fingerprint,
      (SELECT AS STRUCT
         MAX(IF(p.key = 'ga_session_id',
             COALESCE(p.value.int_value, SAFE_CAST(p.value.string_value AS INT64)), NULL)) AS ga_session_id,
         MAX(IF(p.key = 'source', NULLIF(TRIM(p.value.string_value), ''), NULL)) AS ep_source,
         MAX(IF(p.key = 'medium', NULLIF(TRIM(p.value.string_value), ''), NULL)) AS ep_medium,
         MAX(IF(p.key = 'campaign', NULLIF(TRIM(p.value.string_value), ''), NULL)) AS ep_campaign,
         MAX(IF(p.key = 'page_location', NULLIF(TRIM(p.value.string_value), ''), NULL)) AS page_location,
         MAX(IF(p.key = 'gclid', NULLIF(TRIM(p.value.string_value), ''), NULL)) AS gclid,
         COUNTIF(p.key = 'ga_session_id') AS session_id_parameter_count
       FROM UNNEST(e.event_params) p) AS params
    FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*` e
    WHERE _TABLE_SUFFIX BETWEEN '20201101' AND '20210131'
  ),

  flat AS (
    SELECT * EXCEPT(params), params.* FROM extracted
  ),

  -- 2. Ключ сесії та очищений transaction_id (заглушки на кшталт '(not set)' = NULL).
  events AS (
    SELECT *,
      CASE WHEN user_pseudo_id IS NOT NULL
            AND LOWER(user_pseudo_id) NOT IN ('<other>', '<obfuscated>', '(not set)', '(data deleted)', 'null')
            AND ga_session_id IS NOT NULL AND session_id_parameter_count = 1
        THEN TO_JSON_STRING(STRUCT(stream_id, user_pseudo_id, ga_session_id))
      END AS session_key,
      CASE WHEN NULLIF(TRIM(transaction_id_raw), '') IS NOT NULL
            AND LOWER(TRIM(transaction_id_raw)) NOT IN ('<other>', '<obfuscated>', '(not set)', '(data deleted)', 'null')
        THEN TRIM(transaction_id_raw)
      END AS transaction_id
    FROM flat
  ),

  -- 3. Збираємо події кожної сесії.
  session_core AS (
    SELECT
      session_key, stream_id, user_pseudo_id, ga_session_id,
      -- Найперша подія сесії = старт сесії. З неї ж беремо пристрій, мову, ОС, країну.
      ARRAY_AGG(STRUCT(event_timestamp AS ts, device_category, device_language, operating_system, country)
        ORDER BY event_timestamp, event_fingerprint LIMIT 1)[OFFSET(0)] AS first_event,
      -- Перша подія з адресою сторінки = landing page.
      ARRAY_AGG(IF(page_location IS NOT NULL, STRUCT(event_timestamp AS ts, page_location), NULL)
        IGNORE NULLS ORDER BY event_timestamp, event_fingerprint LIMIT 1)[SAFE_OFFSET(0)] AS landing_hit,
      -- Перший page_view: межа "входу" на сайт для пошуку джерела трафіку.
      MIN(IF(event_name = 'page_view', event_timestamp, NULL)) AS first_page_view_ts,
      -- Усі події сесії: для послідовної воронки та атрибуції.
      ARRAY_AGG(STRUCT(event_timestamp AS ts, event_name, event_fingerprint,
        ep_source AS source, ep_medium AS medium, ep_campaign AS campaign, gclid)) AS timeline,
      COUNT(*) AS event_count,
      COUNTIF(event_name = 'session_start') AS session_start_event_count,
      COUNTIF(event_name = 'purchase') AS purchase_event_count,
      COUNTIF(event_name = 'purchase' AND transaction_id IS NULL) AS purchase_events_missing_order_id,
      COUNTIF(event_name = 'purchase' AND transaction_id IS NULL AND revenue_usd > 0) AS unidentified_purchases_with_revenue,
      SUM(IF(event_name = 'purchase' AND transaction_id IS NULL, revenue_usd, NULL)) AS unidentified_revenue_sum
    FROM events
    WHERE session_key IS NOT NULL
    GROUP BY session_key, stream_id, user_pseudo_id, ga_session_id
  ),

  -- 4. Джерело трафіку САМЕ ЦІЄЇ СЕСІЇ: перша подія до першого page_view, що має source/medium/campaign.
  --    traffic_source.* НЕ використовуємо: це джерело першого візиту користувача, а не сесії.
  session_attributes AS (
    SELECT *,
      first_event.ts AS t1,  -- крок 1 воронки: старт сесії
      (SELECT AS STRUCT t.source, t.medium, t.campaign, t.ts
       FROM UNNEST(timeline) t
       WHERE t.ts <= COALESCE(first_page_view_ts, first_event.ts)
         AND (t.source IS NOT NULL OR t.medium IS NOT NULL OR t.campaign IS NOT NULL OR t.gclid IS NOT NULL)
       ORDER BY t.ts, IF(t.event_name = 'session_start', 0, 1), t.event_fingerprint
       LIMIT 1) AS entry_source
    FROM session_core
  ),

  -- 5. Послідовна воронка: кожен крок має бути НЕ РАНІШЕ за попередній (>=, бо події часто мають однаковий час).
  ordered_2 AS (
    SELECT s.*, (SELECT MIN(t.ts) FROM UNNEST(s.timeline) t WHERE t.event_name = 'view_item' AND t.ts >= s.t1) AS t2
    FROM session_attributes s
  ),
  ordered_3 AS (
    SELECT s.*, (SELECT MIN(t.ts) FROM UNNEST(s.timeline) t WHERE t.event_name = 'add_to_cart' AND t.ts >= s.t2) AS t3
    FROM ordered_2 s
  ),
  ordered_4 AS (
    SELECT s.*, (SELECT MIN(t.ts) FROM UNNEST(s.timeline) t WHERE t.event_name = 'begin_checkout' AND t.ts >= s.t3) AS t4
    FROM ordered_3 s
  ),
  ordered_5 AS (
    SELECT s.*, (SELECT MIN(t.ts) FROM UNNEST(s.timeline) t WHERE t.event_name = 'add_shipping_info' AND t.ts >= s.t4) AS t5
    FROM ordered_4 s
  ),
  ordered_6 AS (
    SELECT s.*, (SELECT MIN(t.ts) FROM UNNEST(s.timeline) t WHERE t.event_name = 'add_payment_info' AND t.ts >= s.t5) AS t6
    FROM ordered_5 s
  ),
  ordered_7 AS (
    SELECT s.*, (SELECT MIN(t.ts) FROM UNNEST(s.timeline) t WHERE t.event_name = 'purchase' AND t.ts >= s.t6) AS t7
    FROM ordered_6 s
  ),

  -- 6. Унікальні замовлення: для кожного (stream, користувач, transaction_id) лише перша подія purchase.
  --    Так прибираються дублі. Покупки без ID сюди не входять — їх неможливо дедуплікувати.
  canonical_orders AS (
    SELECT session_key, revenue_usd
    FROM events
    WHERE event_name = 'purchase' AND transaction_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY stream_id, user_pseudo_id, transaction_id
      ORDER BY event_timestamp, event_fingerprint) = 1
  ),
  orders_by_session AS (
    SELECT session_key,
      COUNT(*) AS orders,
      SUM(revenue_usd) AS revenue_usd_sum,
      COUNTIF(revenue_usd IS NULL) AS orders_missing_revenue
    FROM canonical_orders
    WHERE session_key IS NOT NULL
    GROUP BY session_key
  ),

  -- 7. Landing page: шлях без домену і без параметрів (?utm=...), нормалізований для класифікації.
  prepared AS (
    SELECT s.*,
      CASE
        WHEN REGEXP_CONTAINS(landing_hit.page_location, r'^https?://[^/?#]+')
          THEN COALESCE(NULLIF(REGEXP_EXTRACT(landing_hit.page_location, r'^https?://[^/?#]+([^?#]*)'), ''), '/')
        WHEN STARTS_WITH(landing_hit.page_location, '/')
          THEN REGEXP_EXTRACT(landing_hit.page_location, r'^([^?#]*)')
      END AS landing_page,
      LOWER(entry_source.source) AS src,
      LOWER(entry_source.medium) AS med,
      entry_source.campaign AS campaign_raw,
      COALESCE(o.orders, 0) AS orders,
      COALESCE(o.revenue_usd_sum, 0) AS revenue_usd_known,
      COALESCE(o.orders_missing_revenue, 0) AS orders_missing_revenue
    FROM ordered_7 s
    LEFT JOIN orders_by_session o USING (session_key)
  ),
  keys AS (
    SELECT prepared.*,
      CASE
        WHEN landing_page IS NULL
          OR LOWER(landing_hit.page_location) IN ('<other>', '<obfuscated>', '(not set)', '(data deleted)') THEN NULL
        WHEN landing_page = '/' THEN '/'
        ELSE REGEXP_REPLACE(REGEXP_REPLACE(
               REPLACE(REPLACE(LOWER(TRIM(landing_page)), '%20', ' '), '+', ' '),
               r'/+', '/'), r'/+$', '')
      END AS path_key,
      LOWER(NULLIF(TRIM(campaign_raw), '')) AS campaign_key,
      COALESCE(src, '') AS s,
      COALESCE(med, '') AS m,
      -- домен джерела: 'https://m.facebook.com/x' -> 'm.facebook.com'
      RTRIM(COALESCE(REGEXP_EXTRACT(COALESCE(src, ''), r'^(?:[a-z][a-z0-9+.-]*://)?([^/:?#]+)'), ''), '.') AS h,
      LOWER(TRIM(COALESCE(first_event.device_language, ''))) AS lang,
      LOWER(TRIM(COALESCE(first_event.operating_system, ''))) AS os,
      LOWER(TRIM(COALESCE(first_event.country, ''))) AS ctry
    FROM prepared
  )

  -- 8. Фінальна таблиця: зрізи для дашборду + метрики + прапорці кроків воронки.
  SELECT
    'stream_id+user_pseudo_id+transaction_id' AS order_key_policy,
    session_key, stream_id, user_pseudo_id, ga_session_id,
    TIMESTAMP_MICROS(t1) AS session_start_ts,
    DATE(TIMESTAMP_MICROS(t1)) AS session_start_date_utc,
    CAST(session_start_event_count = 0 AS INT64) AS is_start_inferred,  -- 1 = не було події session_start

    -- ---------- Пристрій ----------
    COALESCE(NULLIF(TRIM(first_event.device_category), ''), 'Unknown') AS device_category,
    CASE
      WHEN os IN ('', '(not set)', 'null', 'none') THEN 'Unknown'
      WHEN os IN ('<other>', '<obfuscated>') THEN 'Other / Obfuscated'
      WHEN os = '(data deleted)' THEN 'Data Deleted'
      WHEN os = 'web' THEN 'Web (OS Unspecified)'
      ELSE TRIM(first_event.operating_system)
    END AS operating_system,
    CASE
      WHEN lang IN ('', '(not set)', 'null', 'none', '(data deleted)') THEN 'Unknown'
      WHEN lang IN ('<other>', '<obfuscated>') THEN 'Other / Obfuscated'
      ELSE CASE SPLIT(REPLACE(lang, '_', '-'), '-')[SAFE_OFFSET(0)]
        WHEN 'en' THEN 'English'   WHEN 'de' THEN 'German'     WHEN 'es' THEN 'Spanish'
        WHEN 'fr' THEN 'French'    WHEN 'ko' THEN 'Korean'     WHEN 'zh' THEN 'Chinese'
        WHEN 'ja' THEN 'Japanese'  WHEN 'it' THEN 'Italian'    WHEN 'pt' THEN 'Portuguese'
        WHEN 'ru' THEN 'Russian'   WHEN 'nl' THEN 'Dutch'      WHEN 'pl' THEN 'Polish'
        WHEN 'tr' THEN 'Turkish'   WHEN 'uk' THEN 'Ukrainian'  WHEN 'sv' THEN 'Swedish'
        WHEN 'id' THEN 'Indonesian' WHEN 'vi' THEN 'Vietnamese' WHEN 'th' THEN 'Thai'
        WHEN 'ar' THEN 'Arabic'    WHEN 'hi' THEN 'Hindi'      WHEN 'he' THEN 'Hebrew'
        ELSE SPLIT(REPLACE(lang, '_', '-'), '-')[SAFE_OFFSET(0)]  -- невідомий код лишаємо як є
      END
    END AS device_language,
    CASE
      WHEN ctry IN ('', '(not set)', 'null', 'none') THEN 'Unknown'
      WHEN ctry IN ('<other>', '<obfuscated>') THEN 'Obfuscated / Unknown'
      WHEN ctry = '(data deleted)' THEN 'Data Deleted'
      ELSE TRIM(first_event.country)
    END AS country,

    -- ---------- Landing page ----------
    landing_page,
    CASE
      WHEN path_key IS NULL THEN 'Unknown Landing'
      WHEN path_key = '/' THEN 'Home Page'
      WHEN REGEXP_CONTAINS(path_key, r'^/store\.html$') THEN 'Store Front'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:store|asearch)\.html/quickview(?:/|$)') THEN 'Product preview'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:asearch\.html|shop\.axd/search)(?:/|$)') THEN 'Search'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:basket\.html|shop\.axd/cart)(?:/|$)') THEN 'Cart'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:signin|register|resetpassword|forgot_password)\.html(?:/|$)') THEN 'Account'
      WHEN REGEXP_CONTAINS(path_key, r'^/ordercompleted\.html(?:/|$)') THEN 'Order confirmation'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:checkout|payment|yourinfo)\.html(?:/|$)') THEN 'Checkout'
      WHEN REGEXP_CONTAINS(path_key, r'^/store-policies(?:/|$)') THEN 'Policies & FAQ'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:special-request-form|gpsmap)(?:/|$)') THEN 'Utility / Request'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/(?:bags|lifestyle/bags)(?:/|$)') THEN 'Bags'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/(?:drinkware|lifestyle/drinkware)(?:/|$)') THEN 'Drinkware'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/apparel(?:/|$)') THEN 'Apparel'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/(?:shop by brand|brands)(?:/|$)') THEN 'Shop by Brand'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/lifestyle(?:/|$)') THEN 'Lifestyle'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/(?:stationery|notebooks journals)(?:/|$)') THEN 'Stationery'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/(?:accessories|small goods)(?:/|$)') THEN 'Accessories'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/office(?:/|$)') THEN 'Office'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/electronics(?:/|$)') THEN 'Electronics'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:google(?: rmg)? redesign/clearance|clearance)(?:/|$)') THEN 'Clearance'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/new(?:/|$)') THEN 'New arrivals'
      WHEN REGEXP_CONTAINS(path_key, r'^/google(?: rmg)? redesign/gift cards(?:/|$)') THEN 'Gift cards'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:google(?: rmg)? redesign/(?:campus collection|eco friendly|nest|wearables|kids|5k run)|blm|eco)(?:/|$)') THEN 'Collections'
      WHEN REGEXP_CONTAINS(path_key, r'^/(?:google(?: rmg)? redesign|storeitem\.html)(?:/|$)') THEN 'Merchandise / Unclassified'
      ELSE 'Unclassified URL'
    END AS landing_page_category,

    -- ---------- Джерело трафіку сесії ----------
    COALESCE(src, '(missing)') AS session_source,
    COALESCE(med, '(missing)') AS session_medium,
    COALESCE(campaign_raw, '(missing)') AS session_campaign,
    -- Власне спрощене групування каналів (НЕ точна копія Default Channel Grouping GA4).
    CASE
      WHEN src = '(data deleted)' OR med = '(data deleted)' THEN 'Data Deleted'
      WHEN src IS NULL OR med IS NULL THEN 'Unknown / Partial'
      WHEN src IN ('<other>', '<obfuscated>', '(not set)') OR med IN ('<other>', '<obfuscated>', '(not set)') THEN 'Obfuscated / Unknown'
      WHEN src = '(direct)' AND med = '(none)' THEN 'Direct'
      WHEN med = 'email' THEN 'Email'
      WHEN med IN ('cpc', 'ppc', 'paidsearch')
        AND REGEXP_CONTAINS(src, r'^(google|bing|yahoo|baidu|yandex)(\.|$)') THEN 'Paid Search'
      WHEN med = 'organic' THEN 'Organic Search'
      WHEN med IN ('cpc', 'ppc', 'paidsocial', 'paid_social')
        AND REGEXP_CONTAINS(src, r'facebook|instagram|linkedin|twitter|tiktok') THEN 'Paid Social'
      WHEN med IN ('cpc', 'ppc', 'paidsearch', 'paidsocial', 'paid_social', 'display', 'cpm') THEN 'Paid / Other'
      WHEN med IN ('affiliate', 'affiliates') THEN 'Affiliates'
      WHEN med = 'referral' THEN 'Referral'
      ELSE 'Other'
    END AS channel_grouping,
    -- Компактна група джерела (за доменом, а не за підрядком: 'google' у 'notgoogle.com' не збігається).
    CASE
      WHEN s IN ('', '(missing)', '(not set)', 'null', 'none') THEN 'Unknown'
      WHEN s = '(data deleted)' THEN 'Data Deleted'
      WHEN s IN ('<other>', '<obfuscated>') THEN 'Obfuscated / Unknown'
      WHEN s IN ('(direct)', 'direct') THEN 'Direct'
      WHEN REGEXP_CONTAINS(h, r'(^|\.)googlemerchandisestore\.com$') THEN 'Store Self-Referral'
      WHEN REGEXP_CONTAINS(h, r'(^|\.)(doubleclick\.net|googlesyndication\.com|2mdn\.net)$') THEN 'Ad-Tech Referrals'
      WHEN s = 'google' OR REGEXP_CONTAINS(h, r'^(www\.|m\.)?google\.[a-z]{2,3}(\.[a-z]{2})?$') THEN 'Google'
      WHEN s = 'bing' OR REGEXP_CONTAINS(h, r'(^|\.)bing\.com$') THEN 'Bing'
      WHEN s = 'yahoo' OR REGEXP_CONTAINS(h, r'(^|\.)yahoo\.com$') THEN 'Yahoo'
      WHEN s = 'baidu' OR REGEXP_CONTAINS(h, r'(^|\.)baidu\.com$') THEN 'Baidu'
      WHEN s = 'yandex' OR REGEXP_CONTAINS(h, r'(^|\.)yandex\.(ru|com)$') THEN 'Yandex'
      WHEN s = 'ecosia' OR REGEXP_CONTAINS(h, r'(^|\.)ecosia\.org$') THEN 'Ecosia'
      WHEN s = 'sogou' OR REGEXP_CONTAINS(h, r'(^|\.)sogou\.com$') THEN 'Sogou'
      WHEN s = 'facebook' OR REGEXP_CONTAINS(h, r'(^|\.)(facebook|messenger)\.com$') THEN 'Facebook'
      WHEN s = 'instagram' OR REGEXP_CONTAINS(h, r'(^|\.)instagram\.com$') THEN 'Instagram'
      WHEN s = 'youtube' OR REGEXP_CONTAINS(h, r'(^|\.)(youtube\.com|youtu\.be)$') THEN 'YouTube'
      WHEN s = 'linkedin' OR REGEXP_CONTAINS(h, r'(^|\.)linkedin\.com$') THEN 'LinkedIn'
      WHEN s = 'twitter' OR REGEXP_CONTAINS(h, r'(^|\.)(twitter\.com|x\.com|t\.co)$') THEN 'X / Twitter'
      WHEN s = 'reddit' OR REGEXP_CONTAINS(h, r'(^|\.)reddit\.com$') THEN 'Reddit'
      WHEN s = 'pinterest' OR REGEXP_CONTAINS(h, r'(^|\.)pinterest\.com$') THEN 'Pinterest'
      WHEN s = 'quora' OR REGEXP_CONTAINS(h, r'(^|\.)quora\.com$') THEN 'Quora'
      WHEN REGEXP_CONTAINS(h, r'(^|\.)google\.com$') THEN 'Google Services / Referrals'
      WHEN s = 'partners' THEN 'Partners'
      WHEN m = 'email' OR STARTS_WITH(s, 'newsletter_') THEN 'Email / Newsletter'
      WHEN m IN ('affiliate', 'affiliates') THEN 'Affiliate Partners'
      WHEN m = 'referral' THEN 'Other Referrals'
      ELSE 'Other Sources'
    END AS session_source_group,
    -- Кампанія: версії _v1, _v2... однієї акції об'єднуються в "сімейство".
    CASE
      WHEN campaign_key IS NULL OR campaign_key = '(missing)' THEN '(Missing)'
      WHEN campaign_key = '(data deleted)' THEN '(Deleted)'
      WHEN campaign_key IN ('<other>', '<obfuscated>') THEN '(Obfuscated)'
      WHEN campaign_key = '(not set)' THEN '(Not set)'
      WHEN campaign_key IN ('(direct)', '(organic)', '(referral)', '(none)') THEN '(No named campaign)'
      WHEN REGEXP_CONTAINS(campaign_key, r'^newyear_v[0-9]+$') THEN 'New Year'
      WHEN REGEXP_CONTAINS(campaign_key, r'^holiday_v[0-9]+$') THEN 'Holiday'
      WHEN REGEXP_CONTAINS(campaign_key, r'^blackfriday_v[0-9]+$') THEN 'Black Friday'
      WHEN campaign_key = 'data share promo' THEN 'Data Share Promo'
      ELSE campaign_raw
    END AS campaign_family,

    -- ---------- Метрики ----------
    1 AS sessions,
    orders,                                                    -- унікальні замовлення з transaction_id
    revenue_usd_known,                                         -- виручка унікальних замовлень
    orders_missing_revenue,
    CAST(purchase_event_count > 0 AS INT64) AS purchasing_session,  -- сесія з покупкою (для CR)
    CAST(orders > 0 AS INT64) AS session_with_identified_order,
    event_count,
    purchase_event_count,
    purchase_events_missing_order_id,                          -- покупки без transaction_id
    unidentified_purchases_with_revenue,                       -- з них із сумою > 0 (знаменник AOV)
    COALESCE(unidentified_revenue_sum, 0) AS unidentified_revenue_usd,  -- їхня сума (НЕ входить у revenue)

    -- ---------- Воронка ----------
    -- Observed (відкрита): чи була подія в сесії. Крок 1 = кожна сесія.
    1 AS step_observed_1,
    CAST(EXISTS(SELECT 1 FROM UNNEST(timeline) t WHERE t.event_name = 'view_item') AS INT64) AS step_observed_2,
    CAST(EXISTS(SELECT 1 FROM UNNEST(timeline) t WHERE t.event_name = 'add_to_cart') AS INT64) AS step_observed_3,
    CAST(EXISTS(SELECT 1 FROM UNNEST(timeline) t WHERE t.event_name = 'begin_checkout') AS INT64) AS step_observed_4,
    CAST(EXISTS(SELECT 1 FROM UNNEST(timeline) t WHERE t.event_name = 'add_shipping_info') AS INT64) AS step_observed_5,
    CAST(EXISTS(SELECT 1 FROM UNNEST(timeline) t WHERE t.event_name = 'add_payment_info') AS INT64) AS step_observed_6,
    CAST(EXISTS(SELECT 1 FROM UNNEST(timeline) t WHERE t.event_name = 'purchase') AS INT64) AS step_observed_7,
    -- Ordered (послідовна): кроки пройдені по черзі в межах сесії.
    1 AS step_ordered_1,
    CAST(t2 IS NOT NULL AS INT64) AS step_ordered_2,
    CAST(t3 IS NOT NULL AS INT64) AS step_ordered_3,
    CAST(t4 IS NOT NULL AS INT64) AS step_ordered_4,
    CAST(t5 IS NOT NULL AS INT64) AS step_ordered_5,
    CAST(t6 IS NOT NULL AS INT64) AS step_ordered_6,
    CAST(t7 IS NOT NULL AS INT64) AS step_ordered_7
  FROM keys
),

-- Сесії, що стартували в періоді (UTC), + зрізи дашборду.
-- Порожнє значення зрізу = 'Unknown' (так само, як у Python).
session_rows AS (
  SELECT
    DATE(session_start_ts) AS session_date,
    COALESCE(NULLIF(channel_grouping, ''), 'Unknown') AS channel_grouping,
    COALESCE(NULLIF(session_source_group, ''), 'Unknown') AS session_source_group,
    COALESCE(NULLIF(session_medium, ''), 'Unknown') AS session_medium,
    COALESCE(NULLIF(campaign_family, ''), 'Unknown') AS campaign_family,
    COALESCE(NULLIF(device_category, ''), 'Unknown') AS device_category,
    COALESCE(NULLIF(operating_system, ''), 'Unknown') AS operating_system,
    COALESCE(NULLIF(device_language, ''), 'Unknown') AS device_language,
    COALESCE(NULLIF(country, ''), 'Unknown') AS country,
    COALESCE(NULLIF(landing_page_category, ''), 'Unknown') AS landing_page_category,
    CONCAT('u_', CAST(stream_id AS STRING), '_', user_pseudo_id) AS user_key,
    sessions, orders, purchasing_session,
    purchase_events_missing_order_id, unidentified_purchases_with_revenue,
    revenue_usd_known, unidentified_revenue_usd,
    step_observed_1, step_observed_2, step_observed_3, step_observed_4, step_observed_5, step_observed_6, step_observed_7,
    step_ordered_1, step_ordered_2, step_ordered_3, step_ordered_4, step_ordered_5, step_ordered_6, step_ordered_7
  FROM ga4_sessions
  WHERE session_start_ts >= TIMESTAMP '2020-11-01'
    AND session_start_ts <  TIMESTAMP '2021-02-01'
),

-- Сума сесій на кожному кроці для кожної комбінації зрізів.
grouped AS (
  SELECT
    session_date,
    channel_grouping,
    session_source_group,
    session_medium,
    campaign_family,
    device_category,
    operating_system,
    device_language,
    country,
    landing_page_category,
    SUM(step_observed_1) AS step_observed_1,
    SUM(step_observed_2) AS step_observed_2,
    SUM(step_observed_3) AS step_observed_3,
    SUM(step_observed_4) AS step_observed_4,
    SUM(step_observed_5) AS step_observed_5,
    SUM(step_observed_6) AS step_observed_6,
    SUM(step_observed_7) AS step_observed_7,
    SUM(step_ordered_1) AS step_ordered_1,
    SUM(step_ordered_2) AS step_ordered_2,
    SUM(step_ordered_3) AS step_ordered_3,
    SUM(step_ordered_4) AS step_ordered_4,
    SUM(step_ordered_5) AS step_ordered_5,
    SUM(step_ordered_6) AS step_ordered_6,
    SUM(step_ordered_7) AS step_ordered_7
  FROM session_rows
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
)

-- "Довгий" формат: 1 рядок = комбінація зрізів × тип воронки × крок.
-- Рядки з 0 сесій не виводимо: файл у рази менший, суми не змінюються.
SELECT
  g.session_date,
  g.channel_grouping,
  g.session_source_group,
  g.session_medium,
  g.campaign_family,
  g.device_category,
  g.operating_system,
  g.device_language,
  g.country,
  g.landing_page_category,
  s.funnel_kind,    -- Observed / Ordered
  s.step_order,     -- 1..7 для сортування
  s.step_name,      -- номер у назві = правильний порядок
  s.step_sessions
FROM grouped g
CROSS JOIN UNNEST([
    STRUCT('Observed' AS funnel_kind, 1 AS step_order, '1. Session Start' AS step_name, g.step_observed_1 AS step_sessions),
    ('Observed', 2, '2. View Item', g.step_observed_2),
    ('Observed', 3, '3. Add to Cart', g.step_observed_3),
    ('Observed', 4, '4. Begin Checkout', g.step_observed_4),
    ('Observed', 5, '5. Add Shipping Info', g.step_observed_5),
    ('Observed', 6, '6. Add Payment Info', g.step_observed_6),
    ('Observed', 7, '7. Purchase', g.step_observed_7),
    ('Ordered', 1, '1. Session Start', g.step_ordered_1),
    ('Ordered', 2, '2. View Item', g.step_ordered_2),
    ('Ordered', 3, '3. Add to Cart', g.step_ordered_3),
    ('Ordered', 4, '4. Begin Checkout', g.step_ordered_4),
    ('Ordered', 5, '5. Add Shipping Info', g.step_ordered_5),
    ('Ordered', 6, '6. Add Payment Info', g.step_ordered_6),
    ('Ordered', 7, '7. Purchase', g.step_ordered_7)
]) s
WHERE s.step_sessions > 0
ORDER BY s.funnel_kind, s.step_order, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
