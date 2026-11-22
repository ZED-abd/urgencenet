# Écarts, incidents et solutions

| Symptôme ou écart | Cause observée | Traitement et conséquence |
|---|---|---|
| Le plan est absent de la nouvelle racine | Le dossier actif a changé depuis la rédaction. | Copier la version livrée dans `urgencenet/PLAN_EXECUTION.md` et y suivre les cases. Le PDF reste dans le répertoire source. |
| Les légendes de la page 5 sont décalées dans le texte extrait | L’extraction linéaire perd l’alignement graphique du tableau. | Lecture de la page rendue et vérification avec les §§3.2.1 et 3.3.2. Bronze batch et Silver batch suivent ces chemins. |
| Le PDF mentionne un générateur fourni | Le dossier UrgenceNet contient le PDF seul. | Générateur reconstruit pour le jalon et référentiel synthétique repris du brouillon de préparation. Validation indépendante et régénération à empreinte égale. |
| Docker, Compose et accès aux ressources CIM indisponibles | Exécutables Docker absents. L’accès CIM échoue dans le terminal. | Code du cluster livré. Mémoire relevée par l’API Windows GlobalMemoryStatusEx. |
| `python3.exe` inaccessible | L’alias Windows Store précède un interpréteur réel. | Utiliser `python` sur l’hôte. Le déploiement cible utilise Python 3.10 commun dans ses conteneurs. |
| DNS du registre bloqué lors du premier test | Le terminal isolé n’a pas résolu le registre. | Reprise autorisée. HTTP 401 sur l’URL de base et lecture séparée des manifests après authentification anonyme. |
| Accès refusé aux tags Docker Hub de MinIO et mc | Les anciens manifests renvoient HTTP 401. | Construction depuis les tags sources officiels. Le build Docker reste à lancer. |
| Une installation locale de PySpark 3.5.6 a échoué | Le disque était trop rempli pour l’archive PySpark. | Spark 4.2.0 déjà installé sert aux contrôles locaux, avec la même version PySpark. La cible cluster demeure 3.5.6. |
| La gateway Java a quitté le premier essai | Le lanceur PowerShell de Spark a échoué en sandbox lors de l’utilisation du profil et du dossier temporaire. | La sonde autorisée hors sandbox a vérifié Spark, PySpark et les deux tâches Python. Avertissements Windows à l’arrêt conservés dans la sortie de la sonde. |
| Premier lancement Jupyter impossible | Le noyau global référence un ancien Python 3.11 absent. | Un noyau 3.13 de projet a résolu le lancement. |
| La JVM a refusé de démarrer dans Jupyter | Le fichier de pagination et la mémoire disponible étaient insuffisants. | Essai avec GC série, puis exécution locale des cellules Python dans un seul processus avec heap réduite. Les mesures prises dans ce mode caractérisent ce poste. |
| Listing MinIO et captures cluster indisponibles | Le moteur Docker manque. | Commandes et écrans précis dans `A_FAIRE_PAR_MOI.md`. |

| La lecture Hadoop de l’historique signalait un fichier absent | Le chemin Windows avait un espace déjà encodé en %20 par Python. | Les sources sont passées sous forme de chemins Windows normalisés. Le répertoire des journaux d’événements garde une URI file, requise par Spark. |
| Le sandbox a bloqué le premier test de syntaxe Bash | Git Bash ne pouvait pas créer son objet Windows dans l’environnement isolé. | Les trois scripts ont passé bash -n après autorisation. |
| Le dossier Downloads est devenu non modifiable en cours de travail | La racine autorisée a basculé vers Documents/Codex. | Copie de remise dans Documents/Codex avec conservation de l’historique Git. |
| Le petit lanceur Java n’a pas identifié l’installation Scala au premier essai | Le script Windows d’origine fournit une variable que le lanceur simplifié doit fixer. | Détection de la version binaire Scala à partir du JAR spark-core installé. Notebook 01 et RDD exécutés après diagnostic. |
| Hadoop indiquait « No FileSystem for scheme C » au démarrage du rapport de jobs | Le chemin des journaux d’événements avait été normalisé en chemin Windows comme les sources. | Rétablir une URI file pour le paramètre des journaux. |
| Avertissement Arrow en mode local | Pandas ou PyArrow absent pour l’optimisation de l’UDF de Spark 4.2. | L’UDF Python standard a été utilisée. Le résultat a été comparé à l’expression native. |
| Le PDF archivé différait du fichier rendu | Git a converti ses fins de ligne. | Déclarer les PDF binaires, recréer le ZIP et comparer les octets. |
