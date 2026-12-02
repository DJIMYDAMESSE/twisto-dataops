# -*- coding: utf-8 -*-
"""
!!! CODE VOLONTAIREMENT DÉFECTUEUX - exercice de maintenance (voir docs/MAINTENANCE.md) !!!

Script d'import « historique », tel qu'on peut en hériter en prenant un poste :
il « marche » depuis des années... jusqu'au jour où le format de l'export change.
Ne pas utiliser en production : la version corrigée est src/twisto_dataops/validations.py.

    python legacy/import_validations_legacy.py data/lake/validations_export/validations_20261201.csv
"""
import sys
from datetime import datetime

import psycopg

DSN = "postgresql://twisto:twisto@localhost:5432/twisto"     # mot de passe en dur dans le code


def main(path):
    conn = psycopg.connect(DSN)
    conn.execute("CREATE SCHEMA IF NOT EXISTS legacy")
    conn.execute("""CREATE TABLE IF NOT EXISTS legacy.validations (
                        validation_id TEXT, validated_at TIMESTAMP, stop_id TEXT, route_id TEXT, depot TEXT)""")
    conn.commit()

    f = open(path)                                   # pas d'encodage : sous Windows, « Dépôt » devient « DÃ©pÃ´t »
    lines = f.readlines()
    nb = 0
    for line in lines[1:]:
        try:
            v = line.strip().split(";")
            # le format de date attendu date de l'ancien export (JJ/MM/AAAA)
            d = datetime.strptime(v[1], "%d/%m/%Y %H:%M:%S")
            sql = ("INSERT INTO legacy.validations VALUES ('" + v[0] + "', '" + str(d) + "', '"
                   + v[2] + "', '" + v[3] + "', '" + v[6] + "')")   # SQL construit par concaténation
            conn.execute(sql)
            conn.commit()                            # un commit par ligne : très lent
            nb = nb + 1
        except:                                      # toutes les erreurs sont avalées
            pass
    print("Import terminé")                          # affiché même si 0 ligne a été chargée
    # pas de clé, pas de contrôle de doublons : relancer le script double les données


if __name__ == "__main__":
    main(sys.argv[1])
