# Həftə 5 hesabatı

## Mühit və dataset

- Tələbə ID: `M2026201163`; generatora ötürülən ID: `2026201163`.
- CPU: 8 logical processor, Intel Core i5-8265U @ 1.60 GHz.
- RAM: 8,272,084 KiB görünən RAM (təxminən 7.89 GiB).
- Spark: 4.3.0, `local[*]`, SparkSession `w5_M2026201163`.
- Zona sayı: **163**; gedişlər: **5,361,059**; giriş partition sayı: **8**.
- Aylar üzrə: Yanvar **1,876,050**, Fevral **1,899,251**, Mart **1,585,758**.
- Giriş sxemi: `trip_id long`, `pickup_ts timestamp_ntz`, `pickup_zone long`,
  `distance_km double`, `fare double`, `payment string`.

## Təmizləmə və join

- Mənfi fare-li etibarsız gediş: **10,853**; təmizlənmiş sətir: **5,350,206**.
- `CARD ` yazılışı: **1,339,494** sətir; `trim` + `lower` ilə `card` edilir.
  `cash`/`app` saxlanılır, gediş atılmır.
- Rayon × gün gediş sayı, gəlir və orta məsafə hesablandı. DataFrame və Spark
  SQL nəticələrinin müqayisəsi: **PASS**.
- BroadcastHashJoin aggregate: **14.494 s**; broadcast-sız SortMergeJoin:
  **47.042 s**. Bu run-da broadcast təxminən **3.24×** sürətli oldu.
- Plan sübutları: [broadcast_join_plan.txt](./logs/broadcast_join_plan.txt),
  [non_broadcast_join_plan.txt](./logs/non_broadcast_join_plan.txt).

## Skew və performans

- Ən ağır zona: **18**; **3,116,440 / 5,350,206 = 58.2490%** təmiz gediş.
- 16-bucket salting və adi aqreqasiya nəticələri eyni: **PASS**.
  Salting **24.451 s**, adi aqreqasiya **10.365 s** çəkdi; bu local[*]
  kompüterdə ikinci shuffle-ın overhead-i paylanmış cluster qazancından üstün
  oldu.
- Shuffle partition ölçümü: **200 → 2.570 s**, **8 → 0.617 s**. 163 zone
  qruplu lokal aqreqasiyada 8 partition daha səmərəli oldu.
- İki aqreqasiya cache-siz **3.514 s**; cache materializasiyası **12.270 s**,
  sonra cached aqreqasiyalar **1.748 s**. Yalnız bu iki aqreqasiya üçün cache
  xərci özünü doğrultmur; təkrar istifadədə faydalı ola bilər.
- Eyni zone aqreqasiyası DuckDB-də **0.177 s**, Spark-da (sessiya artıq
  başladıqdan sonra) **0.617 s** oldu; hər iki nəticə **PASS**.

## Data lake və yekun

- Lake: `lake/district_day`, günə görə partitionlanmış Parquet: **84 qovluq,
  84 fayl**.
- 2026-01-03 filtri: **12** rayon nəticəsi. Fiziki planda
  `PartitionFilters: ... pickup_day = 2026-01-03` görünür.
- Bu 5.36M sətirlik data bir kompüterdə işlədiyinə və DuckDB aqreqasiyası
  0.177 s olduğuna görə, yalnız bu iş yükü üçün Spark zəruri deyil. Spark
  tapşırığının əsas faydası paylanmış emal, planlama və cluster miqyasına keçid
  nümunəsidir.
- Sınanan məsləhətlər: `explain("formatted")` planı oxunaqlı göstərdi, DuckDB
  ölçümü isə bu dataset-in tək maşında Spark tələb etmədiyini üzə çıxardı.

Tam ölçmələr və planlar `logs/pipeline.log` və `logs/*_plan.txt`-dədir.
Spark UI-nin layihə adı görünən görüntüsü `screenshots/spark_jobs_running.png`
faylındadır. Real terminal pəncərəsinin whoami/date screenshot-u təhvil
verməzdən əvvəl əlavə edilməlidir; komanda nəticələri `screenshots/terminal_proof.txt`
faylında saxlanır.
