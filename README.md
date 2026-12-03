# PageRank

Projet de Master 2 Informatique ATAL à Nantes Université. Le projet porte sur PageRank et Personalized PageRank en Python avec les DataFrames PySpark, puis sur leur expérimentation distribuée avec Dataproc.

## Démarrage local sous Windows

Utiliser Python 3.11 et un JDK 17. Sous Windows, les workers de PySpark 3.5.3 peuvent échouer à partir de Python 3.12. [Ticket Apache Spark](https://issues.apache.org/jira/browse/SPARK-53759)

Dans PowerShell, à la racine du dépôt, adapter `JAVA_HOME` à l’emplacement du JDK si nécessaire. Créer l’environnement virtuel au premier démarrage.

```powershell
$env:JAVA_HOME = "$env:LOCALAPPDATA\Programs\Zulu17\zulu17.70.201-ca-jdk17.0.21.1-win_x64"
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:SPARK_LOCAL_IP = '127.0.0.1'
python -m pip install -r requirements.txt
```

Pour les sessions suivantes, réactiver `.venv` et redéfinir les trois variables de session. Si la stratégie PowerShell bloque l’activation, utiliser directement `.\.venv\Scripts\python.exe` à la place de `python`.

Les dépôts pédagogiques sont conservés dans `references/`. Les données et les résultats locaux sont ignorés par Git. Google Cloud CLI (`gcloud`) servira aux futures expérimentations Dataproc.
