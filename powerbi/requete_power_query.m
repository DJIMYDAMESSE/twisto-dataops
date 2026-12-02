// Exemple : charger la table de faits des validations depuis PostgreSQL
// (Accueil > Obtenir les données > Requête vide > Éditeur avancé)
let
    Source   = PostgreSQL.Database("localhost:5432", "twisto"),
    Faits    = Source{[Schema = "mart", Item = "fact_validations_hour"]}[Data],
    Typage   = Table.TransformColumnTypes(Faits, {
                   {"val_date", type date}, {"val_hour", Int64.Type}, {"nb_validations", Int64.Type}}),
    // Garde-fou : on ne charge que les 13 derniers mois
    Filtre   = Table.SelectRows(Typage, each [val_date] >= Date.AddMonths(Date.From(DateTime.LocalNow()), -13))
in
    Filtre
