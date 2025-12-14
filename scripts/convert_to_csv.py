import pandas as pd

# Lire le fichier Excel
df = pd.read_excel('data/raw/online_retail_II.xlsx', sheet_name='Year 2009-2010')

# Sauvegarder en CSV
df.to_csv('data/raw/online_retail.csv', index=False, encoding='utf-8')

print(f"✅ Conversion terminée :  {len(df)} lignes")
print(f"📊 Colonnes : {list(df.columns)}")