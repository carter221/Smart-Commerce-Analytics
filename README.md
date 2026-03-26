# Smart Commerce Analytics — Pipeline Medallion Databricks

Pipeline data de bout en bout sur **Databricks** suivant l'architecture **Medallion** (Bronze / Silver / Gold) appliqué à un jeu de données e-commerce brésilien, avec un dashboard **Looker Studio** pour la visualisation des KPIs métiers.

---
<img width="1148" height="463" alt="Screenshot 2026-03-12 at 01 38 39" src="https://github.com/user-attachments/assets/9c007ce0-9ddf-4738-a0fe-c77e60ae1ad9" />

<img width="1440" height="900" alt="Screenshot 2026-03-09 at 16 00 35" src="https://github.com/user-attachments/assets/bb08c41f-8e02-4ae5-b03e-ac66d2e5ba14" />
<img width="1440" height="900" alt="Screenshot 2026-03-09 at 15 58 55" src="https://github.com/user-attachments/assets/06d0f3cc-93d9-4183-bd6b-51620dea2bf2" />
<img width="1440" height="900" alt="Screenshot 2026-03-09 at 15 57 53" src="https://github.com/user-attachments/assets/b10494b2-2cf2-4952-9d7c-5c9def133204" />

## Aperçu du projet

Ce projet simule un pipeline de data engineering réel appliqué au dataset Olist (marketplace brésilienne).  
L'objectif est de transformer des données transactionnelles brutes en KPIs métiers actionnables, en suivant les bonnes pratiques de l'ingénierie de la donnée moderne.

| Couche | Rôle | Outils |
|--------|------|--------|
| Bronze | Ingestion brute depuis les sources CSV | Databricks, Delta Lake |
| Silver | Nettoyage, déduplication, typage | PySpark, Delta Live Tables |
| Gold | Agrégation des KPIs métiers | PySpark |
| Dashboard | Visualisation BI interactive | Looker Studio |

---

## Architecture

```
Sources CSV (5 fichiers)
        |
        v
+------------------+
|     BRONZE       |  Ingestion brute — tables Delta
|   (5 tables)     |  bronze_orders, bronze_customers,
+--------+---------+  bronze_products, bronze_payments,
         |            bronze_order_items
         v
+------------------+
|     SILVER       |  Données nettoyées et typées
|   (5 tables)     |  Gestion des nulls, déduplication,
+--------+---------+  parsing des timestamps
         |
         v
+------------------+
|      GOLD        |  KPIs métiers — prêts pour la BI
|   (5 tables)     |  Agrégations, jointures, métriques
+--------+---------+
         |
         v
+---------------------------+
|     LOOKER STUDIO         |  Dashboard interactif 3 pages
|     Dashboard             |  Connexion OAuth vers Databricks
+---------------------------+
```

---

## Tables Gold

| Table | Description |
|-------|-------------|
| gold_sales_by_month | Chiffre d'affaires mensuel, nombre de commandes, panier moyen |
| gold_top_products | Top produits par catégorie — revenus et volumes |
| gold_customer_profile | Segmentation clients par ville, état, dépenses |
| gold_delivery_analysis | Délai de livraison moyen par année |
| gold_payment_analysis | Répartition des moyens de paiement et mensualités |

---

## Dashboard Looker Studio

Lien : https://lookerstudio.google.com/reporting/9b301493-178f-4f2c-8ef1-149d3ef42141

### Page 1 — Executive Summary
- Chiffre d'affaires total, nombre de commandes, panier moyen, délai de livraison moyen
- Ventes par mois (graphique à barres)
- Top 10 catégories de produits (treemap)

### Page 2 — Performance commerciale 2018
- Comparaison CA et commandes vs 2017 (+19.4% de revenus)
- Répartition des moyens de paiement (carte de crédit 74.6%)
- Tendances mensuelles du CA et du panier moyen

### Page 3 — Vue annuelle 2016-2018
- Evolution du CA de 2016 à 2018
- Amélioration des délais de livraison (-37% sur 3 ans)
- Top villes par dépenses totales

---

## Stack technique

| Catégorie | Outils |
|-----------|--------|
| Plateforme | Databricks (Free Trial) |
| Stockage | Delta Lake, Unity Catalog |
| Pipeline | Delta Live Tables (DLT) |
| Traitement | PySpark, Python |
| Orchestration | Databricks Workflows |
| Visualisation | Looker Studio (OAuth) |
| Versioning | Git |

---

## Structure du projet

```
smart-commerce-analytics/
|
+-- transformations/
|   +-- bronze.py          # Ingestion CSV -> tables Delta
|   +-- silver.py          # Nettoyage et typage
|   +-- gold.py            # Agrégation des KPIs
|   +-- utils.py           # UDFs partagées
|
+-- data/
|   +-- (dataset Olist — non versionné)
|
+-- screenshots/
|   +-- dlt_graph.png      # Graphe du pipeline DLT
|   +-- dashboard.png      # Dashboard Looker Studio
|
+-- README.md
```

---

## Lancer le projet

### Prérequis
- Compte Databricks (Free Trial ou workspace)
- Dataset Olist — disponible sur Kaggle : https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

### 1. Déposer les données

```
/Volumes/workspace/default/ecom-analytiq/
+-- olist_orders_dataset.csv
+-- olist_customers_dataset.csv
+-- olist_products_dataset.csv
+-- olist_order_payments_dataset.csv
+-- olist_order_items_dataset.csv
```

### 2. Créer le pipeline Delta Live Tables

1. Aller dans Workflows -> Delta Live Tables -> Create Pipeline
2. Nom : Ecommerce Pipeline
3. Ajouter les notebooks : bronze.py, silver.py, gold.py
4. Target schema : workspace.default
5. Cliquer sur Start

### 3. Connecter Looker Studio

1. Ouvrir Looker Studio : https://lookerstudio.google.com
2. Ajouter un connecteur -> Databricks
3. S'authentifier via OAuth
4. Sélectionner les tables workspace.default.gold_*

---

## Résultats clés

```
15 tables Delta créées (5 Bronze + 5 Silver + 5 Gold)
Chiffre d'affaires 2018 : 12.7M BRL (+19.4% vs 2017)
Délai de livraison moyen : 12 jours en 2018 (-37% vs 2016)
Nombre de commandes 2018 : 47 084 (+17.5% vs 2017)
Moyen de paiement dominant : Carte de crédit (74.6%)
```

---

## Auteur

**Judicaël SEITCHA** — Data Engineer  
sjudicael3@gmail.com  
https://github.com/Carter221
