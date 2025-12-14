# Retail Analytics Pipeline

Pipeline ETL complet pour l'analyse de données de vente en ligne avec Apache Spark et Power BI.

## 📊 Description

Ce projet implémente un pipeline de données end-to-end pour analyser les données de vente en ligne. Il utilise Apache Spark pour le traitement ETL et prépare les données pour la visualisation dans Power BI.

## 🏗️ Architecture

```
Data Source (CSV) → Spark ETL → Data Warehouse → Power BI
```

- **Extract**: Lecture des données brutes depuis `data/raw/online_retail.csv`
- **Transform**: Nettoyage, transformation et agrégation avec PySpark
- **Load**: Export vers des fichiers CSV optimisés pour Power BI

## 📁 Structure du Projet

```
Projet-BI/
├── data/
│   ├── raw/              # Données sources
│   ├── processed/        # Données intermédiaires
│   └── output/           # Sorties Spark (format Spark)
├── powerbi/
│   └── data/             # Données formatées pour Power BI
├── scripts/
│   ├── spark_etl.py      # Pipeline ETL principal
│   ├── prepare_powerbi.py # Préparation données Power BI
│   └── convert_to_csv.py # Conversion format Spark → CSV
└── venv/                 # Environnement virtuel Python
```

## 🔧 Prérequis

- Python 3.8+
- Apache Spark 3.x
- Librairies Python:
  - pyspark
  - pandas

## 🚀 Installation

1. Cloner le repository:
```bash
git clone <url-du-repo>
cd Projet-BI
```

2. Créer et activer l'environnement virtuel:
```bash
python -m venv venv
.\venv\Scripts\Activate.ps1  # Windows PowerShell
```

3. Installer les dépendances:
```bash
pip install pyspark pandas
```

## 💻 Utilisation

### 1. Exécuter le pipeline ETL Spark

```bash
python scripts/spark_etl.py
```

Ce script:
- Charge les données brutes
- Nettoie et transforme les données
- Crée les dimensions et tables de faits
- Génère des agrégations analytiques

### 2. Préparer les données pour Power BI

```bash
python scripts/prepare_powerbi.py
```

Convertit les sorties Spark en CSV utilisables dans Power BI.

### 3. Conversion manuelle (optionnel)

```bash
python scripts/convert_to_csv.py
```

## 📊 Données Générées

### Dimensions
- **dim_customers**: Données clients (CustomerID, Country)
- **dim_products**: Catalogue produits (StockCode, Description)

### Faits
- **fact_sales**: Transactions de vente détaillées

### Agrégations
- **sales_by_country**: Ventes par pays
- **sales_by_month**: Ventes mensuelles
- **top_products**: Top produits par revenus

## 📈 Intégration Power BI

Les fichiers CSV dans `powerbi/data/` peuvent être importés directement dans Power BI pour créer des tableaux de bord interactifs.

**Visualisations suggérées:**
- Carte géographique des ventes par pays
- Évolution temporelle des ventes
- Top 10 produits
- Analyse client RFM

## 🤝 Contribution

Les contributions sont les bienvenues! N'hésitez pas à ouvrir une issue ou soumettre une pull request.

## 📝 License

Ce projet est sous licence MIT.
