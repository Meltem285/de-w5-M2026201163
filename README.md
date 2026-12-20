# Həftə 5 — PySpark, skew və data lake

Tələbə ID: `M2026201163`; generatora ötürülən rəqəmli ID: `2026201163`.

## Başlatma

Java 17+ JDK quraşdırıb `JAVA_HOME`/`PATH` təyin edin, sonra asılılıqları
(`python -m pip install -r requirements.txt`) qurduqdan sonra layihə
qovluğunda:

```powershell
python gen_w5.py 2026201163
python src/pipeline.py --id 2026201163
```

SparkSession adı `w5_M2026201163`, master `local[*]` olacaq. Spark UI normalda
`http://localhost:4040` ünvanında görünür. İcra zamanı `logs/pipeline.log` və
`logs/*_plan.txt` plan sübutları yazılır; Spark UI ekran görüntülərini
`screenshots/` qovluğuna əlavə edin. Xam trips/ və zones CSV faylları Git-ə
daxil edilmir.

Windows-da Spark-in lokal Hadoop fayl sistemi üçün uyğun `winutils.exe` və
`hadoop.dll` tələb oluna bilər (`HADOOP_HOME` təyin edin); bunları repoya
əlavə etməyin. Alternativ olaraq WSL2/Linux mühitində işlədin.

Əsas nəticələr, maşın resursları və ölçmələr `REPORT.md`-də saxlanılır.
