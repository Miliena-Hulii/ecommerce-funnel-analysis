# Воронка продажів e-commerce: GA4 → BigQuery → Tableau

Дашборд для маркетологів: трафік, конверсія та воронка покупки інтернет-магазину
(Google Merchandise Store) за період **01.11.2020 – 31.01.2021**.

- **Дашборд (Tableau Public):** [посилання]([https://public.tableau.com/](https://public.tableau.com/app/profile/miliena.hulii/viz/E-commerceSalesFunnelDashboard/e-commerce))
- **Збережений запит BigQuery:** [посилання]([https://console.cloud.google.com/bigquery](https://console.cloud.google.com/bigquery?sq=1009557519207:3fbca196cd114e5490d20e1a258496c8))

## Дані

Публічний датасет GA4: `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`.
Сирі події агрегуються в SQL до рівня сесії, далі Python перевіряє дані та готує два CSV для Tableau.

```
GA4 events (BigQuery) ──► sql/ga4_sessions.sql ──► src/ga4_dashboard_export.py ──► metrics.csv + funnel.csv ──► Tableau
                          1 рядок = 1 сесія          перевірки + агрегація
```

## Структура репозиторію

| Файл | Що робить |
|---|---|
| `sql/ga4_sessions.sql` | Уся бізнес-логіка: сесії, замовлення, джерело трафіку, landing page, кроки воронки, групування для фільтрів |
| `sql/metrics.sql` | Готова таблиця `metrics.csv` прямо в BigQuery (без Python) |
| `sql/funnel.sql` | Готова таблиця `funnel.csv` прямо в BigQuery (без Python) |
| `src/ga4_dashboard_export.py` | Запускає SQL, перевіряє цілісність даних, агрегує сесії до «день × зрізи», зберігає CSV |
| `requirements.txt` | Залежності Python |

## Визначення метрик

| Метрика | Визначення |
|---|---|
| **Session** | `stream_id + user_pseudo_id + ga_session_id`; дата сесії = час першої події (UTC) |
| **Orders** | унікальні `transaction_id` (дублі подій purchase прибрано) + покупки без ID |
| **Revenue** | `purchase_revenue_in_usd` замовлень + покупок без ID |
| **AOV** | Revenue / замовлення з відомою сумою |
| **CR** | сесії з покупкою / усі сесії |

**Атрибуція на рівні сесії:** покупка отримує дату, канал, landing page і пристрій сесії, в якій відбулася.
Джерело трафіку береться з параметрів подій сесії (`source / medium / campaign`), а не з `traffic_source`,
бо `traffic_source` описує перший візит користувача, а не поточну сесію.

## Воронка (7 кроків)

Session Start → View Item → Add to Cart → Begin Checkout → Add Shipping Info → Add Payment Info → Purchase

- **Observed** — сесії, в яких була подія кроку, незалежно від попередніх кроків.
- **Ordered** — сесії, які пройшли всі попередні кроки по черзі (кожен крок не раніше попереднього).

## Як запустити (Google Colab)

```python
!git clone https://github.com/<your-username>/ga4-ecommerce-funnel.git
%cd ga4-ecommerce-funnel
```

У файлі `src/ga4_dashboard_export.py` вкажіть свій `PROJECT_ID`, потім:

```python
%run src/ga4_dashboard_export.py
```

Скрипт попросить авторизацію Google, покаже оцінку обсягу запиту (dry run), виведе підсумкові метрики
для звірки з дашбордом і завантажить `metrics.csv` та `funnel.csv`.

### Без Python (лише BigQuery)

Запустіть `sql/metrics.sql` і `sql/funnel.sql` у консолі BigQuery → **Save results → CSV**.
Результат той самий, що дає Python (сесії з `ga4_sessions.sql` агрегуються тими ж правилами).
Python додатково виконує перевірки цілісності даних, яких немає в чистому SQL.

Перевірки даних зупиняють експорт з помилкою (а не рахують мовчки), якщо, наприклад:
повторюється ключ сесії, послідовна воронка більша за відкриту, замовлень більше, ніж подій purchase,
або агрегація змінила будь-яку суму.

## Основні висновки

- **Пік сезону 26.11 – 17.12:** сесій на день на 36% більше, CR 1,9%, 47% усього доходу.
- **Після 18 грудня CR падає вдвічі** (до ~1,0%), хоча трафік лишається; головна причина —
  конверсія «перегляд товару → кошик» знизилася з 33% до 21%.
- **Найбільша втрата — перший крок:** лише 21% сесій доходять до перегляду товару.
- **Organic Search** дає найбільше трафіку (CR 1,5%); **Direct** (0,53%) і **Paid Search** (0,35%) конвертують у 3–4 рази гірше.
- **Apparel** — друга landing page за трафіком, але CR 0,77% проти 1,69% у головної сторінки.
- **Кореляційний аналіз** (67 днів): CR найсильніше пов'язаний з трьома верхніми кроками воронки
  (r = 0,70–0,74); кроки оплати майже не пов'язані з коливаннями CR.

## Обмеження даних

- Датасет публічний і частково замаскований: у ~52% сесій джерело трафіку невідоме (Unknown, Data Deleted, Obfuscated).
- `add_to_cart` майже не трекався до 26.11.2020: кроки з кошиком за 1–25 листопада недостовірні.
- `begin_checkout` і `add_shipping_info` спрацьовують майже одночасно: крок Checkout → Shipping ≈ 100%.
- 906 подій purchase без `transaction_id` входять в Orders і Revenue, але їх неможливо дедуплікувати.
