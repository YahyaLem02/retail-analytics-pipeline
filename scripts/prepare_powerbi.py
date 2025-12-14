import os
import shutil
import glob

# Créer le dossier de destination
os.makedirs("powerbi/data", exist_ok=True)

folders = [
    "fact_sales",
    "dim_products", 
    "dim_customers",
    "sales_by_month",
    "sales_by_country",
    "top_products"
]

for folder in folders:
    # Trouver le fichier CSV
    csv_files = glob.glob(f"data/output/{folder}/*.csv")
    csv_files = [f for f in csv_files if "part-" in f]
    
    if csv_files:
        source = csv_files[0]
        destination = f"powerbi/data/{folder}. csv"
        shutil.copy(source, destination)
        print(f"✅ {folder}. csv créé")

print("\n✅ Fichiers prêts dans powerbi/data/")