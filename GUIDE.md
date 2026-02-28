# 🏆 Guide Ultime : Match Day - Sentiment Analysis

Ce guide contient toutes les étapes pour piloter votre système d'analyse en temps réel.

---

## 🛠️ 1. Avant le match (Préparation)

**Étape A : Configurer le lien YouTube**
1. Trouvez le live YouTube que vous souhaitez analyser.
2. Ouvrez le fichier [.env](file:///c:/Users/Hakim%20bn.DESKTOP-LNFAP57/Desktop/Real_Time_Sentiment_Analysis/.env).
3. Modifiez la ligne `YOUTUBE_LIVE_URLS` avec votre lien.
   *Exemple : `YOUTUBE_LIVE_URLS=https://www.youtube.com/live/ID_VIDEO`*
4. **Sauvegardez** le fichier `.env`.

**Étape B : Lancement global**
Pour que tout soit configuré automatiquement (Base de données Hive, Spark, Kafka), utilisez obligatoirement ce script :
```bash
./scripts/start.sh
```
> [!NOTE]
> Ce script fait tout pour vous : il lance les serveurs, crée les tables de données et démarre l'analyse Spark.

---

## 📊 2. Pendant le match (Suivi et Analyse)

**Accès au Dashboard Premium** 
Ouvrez votre navigateur sur : 👉 **[http://localhost:8501](http://localhost:8501)**

**Ce qu'il faut surveiller :**
- **Pulse Peaks** : Si vous voyez un message "PULSE SPIKE DETECTED", c'est qu'une action intense vient d'avoir lieu (probablement un but !).
- **Trending Topics** : Regardez quels mots (GOAL, VAR, SACK) montent en flèche.
- **Top Contributors** : Voyez qui sont les fans les plus actifs dans le chat.

**Vérifier les flux (si besoin) :**
Si les données ne bougent pas, tapez cette commande pour voir ce que le collecteur reçoit :
```bash
docker logs -f kafka-producer
```

---

## 🛑 3. Après le match (Arrêt et Sauvegarde)

### A. Arrêter le projet en GARDANT les données
Pour arrêter les serveurs sans supprimer les commentaires collectés dans le "Data Lake" (HDFS) :
```bash
docker-compose down
```
> [!IMPORTANT]
> **Tant que vous n'ajoutez pas l'option `-v`**, vos données restent en sécurité dans les volumes Docker. Pour reprendre l'analyse ou consulter les données plus tard, relancez simplement `./scripts/start.sh`.

### B. Sauvegarder les résultats du Dashboard
Voici comment figer vos analyses pour les partager ou les classer :

1. **Rapport PDF (Recommandé)** : 
   - Faites `Ctrl + P` sur la page du Dashboard.
   - Choisissez "Enregistrer au format PDF". Cela crée un rapport visuel complet avec tous les graphiques.
2. **Exportation des données brutes** :
   - Sur chaque graphique, passez la souris en haut à droite.
   - Cliquez sur "Download as CSV" pour obtenir les chiffres sous format Excel.
3. **Capture d'écran haute définition** :
   - Utilisez `Win + Shift + S` pour capturer les zones les plus intéressantes (Timeline, Donut Chart).

---

## 🧹 4. Réinitialisation Totale (Effacement manuel)
Si vous voulez vider totalement le système et repartir à zéro pour un nouveau match :
```bash
docker-compose down -v
```
> [!CAUTION]
> L'option `-v` supprime définitivement toutes les données de HDFS et les historiques Kafka.

---

## 🆘 Aide rapide
- **Dashboard vide ?** : Attendez 1 à 2 minutes après le lancement pour que Spark commence à traiter les premières données.
- **Erreur de table Hive ?** : Relancez `./scripts/start.sh`. Il va corriger la structure de la base automatiquement.

**Bonne analyse et que le match soit intense !** ⚽🔥
