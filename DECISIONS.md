# Qərar jurnalı

1. **Shuffle partition sayı:** 200 və 8 ölçüldü. 163 zona üzrə aqreqasiya 200 partition-da 2.570 s, 8 partition-da 0.617 s oldu; local[*] üçün 8 seçilir. Alternativ: standart 200-ü saxlamaq — kiçik nəticədə task/scheduler overhead-i çoxaldı.
2. **Join strategiyası:** zones CSV-si explicit broadcast inner join ilə birləşdirildi: 14.494 s, broadcast-sız sort-merge 47.042 s. Alternativ sort-merge lookup cədvəlini shuffle edir və bu ölçüdə 3.24× yavaş oldu.
3. **Lake partition açarı:** `pickup_day`, çünki filtr sorğusu gün üzrədir. 84 gün qovluğu yarandı və fiziki planda `PartitionFilters` yoxlanıldı. Alternativ `pickup_zone` — zonalar üzrə sorğu tələb olunmadığı halda bölmələrin sayını/kiçik faylları artıra bilər.
4. **Skew azaltma:** `trip_id`-dən deterministik `xxhash64` duzu ilə 16 bucket, iki mərhələli aqreqasiya. Nəticə adi aqreqasiyaya bərabər, lakin local run-da 24.451 s vs 10.365 s oldu; salting-in overhead-i üstün gəldi. Alternativ hot zone-u silmək real məlumatı itirərdi.
