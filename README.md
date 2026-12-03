# PageRank

Projet de Master 2 Informatique ATAL à Nantes Université. Le projet porte sur PageRank et Personalized PageRank en Python avec les DataFrames PySpark, puis sur leur expérimentation distribuée avec Dataproc.

## Démarrage local sous Ubuntu (WSL2)

Dans un terminal Ubuntu, installer Git, curl et Java 17, puis cloner le dépôt privé dans le système de fichiers Linux. Pour l’authentification GitHub en HTTPS, voir le [guide Git sous WSL](https://learn.microsoft.com/windows/wsl/tutorials/wsl-git#git-credential-manager-setup).

```bash
sudo apt update
sudo apt install git curl openjdk-17-jdk-headless
mkdir -p ~/projects
git clone https://github.com/StuartGP-dev/PageRank.git ~/projects/PageRank
cd ~/projects/PageRank
```

Utiliser [uv](https://docs.astral.sh/uv/getting-started/installation/) pour installer Python 3.11 et créer l’environnement virtuel avec PySpark 3.5.3.

```bash
uv python install 3.11
uv venv --python 3.11 --seed .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
```

Pour chaque nouvelle session locale, activer l’environnement et sélectionner son interpréteur pour les workers Spark.

```bash
cd ~/projects/PageRank
source .venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
```

## Dépôts pédagogiques

```bash
mkdir -p references
git clone https://github.com/momo54/large-scale-spark.git references/large-scale-spark
git clone https://github.com/momo54/large-scale-dataproc.git references/large-scale-dataproc
git clone https://gitlab.univ-nantes.fr/molli-p/spark-demos.git references/spark-demos
```

Git ignore les dépôts pédagogiques, les données et les résultats locaux.

## Google Cloud CLI

Suivre la [procédure Debian et Ubuntu de Google](https://docs.cloud.google.com/sdk/docs/install-sdk/) pour installer `google-cloud-cli`. Vérifier l’installation avec `gcloud version` et consulter les commandes disponibles avec `gcloud dataproc --help`.
