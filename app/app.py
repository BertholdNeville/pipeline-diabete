# Application de pré-dépistage du diabète (BRFSS 2015)
# Mode local : le dossier passe par Kafka et Spark Streaming
# Mode cloud : le score est calculé dans l'application avec les paramètres du modèle

import json
import math
import os
import time
import uuid

import altair as alt
import pandas as pd
import streamlit as st

DOSSIER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "donnees")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "")

BLEU, BLEU_PALE, GRIS = "#257de0", "#b6d5f8", "#666666"

AGES = ["18-24", "25-29", "30-34", "35-39", "40-44", "45-49", "50-54",
        "55-59", "60-64", "65-69", "70-74", "75-79", "80 et plus"]
REVENUS = ["< 10 k$", "10-15 k$", "15-20 k$", "20-25 k$", "25-35 k$",
           "35-50 k$", "50-75 k$", "75 k$ et plus"]
EDUCATION = ["Jamais scolarisé", "Primaire", "Secondaire partiel", "Diplôme d'études secondaires",
             "Collège ou université partiel", "Diplôme universitaire"]
SANTE = ["Excellente", "Très bonne", "Bonne", "Passable", "Mauvaise"]
NOMS_VARIABLES = {
    "hypertension": "Hypertension", "cholesterol": "Cholestérol élevé", "infarctus": "Antécédent d'infarctus",
    "avc": "Antécédent d'AVC", "fumeur": "Tabagisme", "activite_physique": "Activité physique",
    "couverture_sante": "Couverture santé", "sexe": "Sexe", "groupe_age": "Âge", "revenu": "Revenu",
    "education": "Éducation", "sante_generale": "Santé perçue", "imc": "IMC",
    "jours_sante_physique": "Jours de mauvaise santé physique", "jours_sante_mentale": "Jours de mauvaise santé mentale",
}
NOMS_FACTEURS = {"hypertension": "Hypertension", "cholesterol": "Cholestérol élevé",
                 "obesite": "Obésité (IMC ≥ 30)", "inactivite": "Inactivité physique", "fumeur": "Tabagisme"}

st.set_page_config(page_title="Pré-dépistage du diabète", page_icon="🩺", layout="wide")


@st.cache_data
def lire(nom):
    return pd.read_csv(os.path.join(DOSSIER, f"{nom}.csv"))


@st.cache_data
def parametres_modele():
    with open(os.path.join(DOSSIER, "modele.json"), encoding="utf-8") as f:
        return json.load(f)


def fr(x, decimales=1):
    return f"{x:,.{decimales}f}".replace(",", " ").replace(".", ",")


def score_local(dossier, p):
    z = p["intercept"]
    contributions = {}
    for v, mu, sd, w in zip(p["variables"], p["moyennes"], p["ecarts_types"], p["coefficients"]):
        x = dossier.get(v)
        x = p["remplacement"][v] if x is None else x
        c = w * (x - mu) / sd
        contributions[v] = c
        z += c
    return round(100 / (1 + math.exp(-z)), 1), contributions


def niveau(score):
    if score >= 70:
        return "élevé"
    if score >= 40:
        return "modéré"
    return "faible"


def score_kafka(dossier, delai_max=30):
    from confluent_kafka import Consumer, Producer

    consommateur = Consumer({"bootstrap.servers": KAFKA, "group.id": f"app-{uuid.uuid4()}",
                             "auto.offset.reset": "earliest"})
    consommateur.subscribe(["scores-risque"])
    producteur = Producer({"bootstrap.servers": KAFKA})
    producteur.produce("dossiers-patients", key=dossier["id_dossier"], value=json.dumps(dossier))
    producteur.flush(10)

    debut = time.time()
    try:
        while time.time() - debut < delai_max:
            message = consommateur.poll(1.0)
            if message is None or message.error():
                continue
            resultat = json.loads(message.value())
            if resultat.get("id_dossier") == dossier["id_dossier"]:
                resultat["attente_s"] = round(time.time() - debut, 1)
                return resultat
    finally:
        consommateur.close()
    return None


# ---------------------------------------------------------------- en-tête

st.title("Pré-dépistage du diabète")
st.caption("Pipeline Big Data sur l'enquête BRFSS 2015 du CDC : HDFS, Spark, MLlib, Kafka. "
           "Projet pédagogique, ce n'est pas un avis médical.")
if KAFKA:
    st.success(f"Mode local : les dossiers sont notés en temps réel par Spark Streaming (Kafka : {KAFKA}).")
else:
    st.info("Mode démonstration : le score est calculé dans l'application, avec les paramètres du modèle entraîné par Spark.")

onglet_tableau, onglet_patient, onglet_projet = st.tabs(["Tableau de bord", "Évaluer un patient", "À propos du projet"])

# ---------------------------------------------------------------- tableau de bord

with onglet_tableau:
    k = lire("kpi").iloc[0]
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Répondants analysés", fr(k["repondants"], 0))
    c2.metric("Prévalence du diabète", f"{fr(k['prevalence_diabete_pct'])} %")
    c3.metric("Prévalence du prédiabète", f"{fr(k['prevalence_prediabete_pct'])} %")
    c4.metric("IMC moyen, diabétiques", fr(k["imc_moyen_diabetiques"]),
              f"{fr(k['imc_moyen_diabetiques'] - k['imc_moyen_non_diabetiques'])} vs non diabétiques",
              delta_color="off")
    c5.metric("Diabétiques hypertendus", f"{fr(k['hypertendus_chez_diabetiques_pct'])} %")

    st.divider()
    gauche, droite = st.columns(2)

    with gauche:
        st.subheader("Q1 — La prévalence augmente avec l'âge")
        q1 = lire("q1_age").sort_values("groupe_age")
        ordre_ages = list(q1["tranche_age"])
        ligne = alt.Chart(q1).mark_line(color=BLEU, strokeWidth=2, point=alt.OverlayMarkDef(color=BLEU, size=60)).encode(
            x=alt.X("tranche_age:N", sort=ordre_ages, title="Tranche d'âge (ans)", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("diabete_pct:Q", title="Prévalence du diabète (%)", scale=alt.Scale(domain=[0, 25])),
            tooltip=[alt.Tooltip("tranche_age:N", title="Âge"), alt.Tooltip("diabete_pct:Q", title="Prévalence (%)")],
        )
        st.altair_chart(ligne, use_container_width=True)
        st.caption("Hausse de plus de 2 points par tranche dès 40 ans ; recul après 75 ans (biais de survie).")

    with droite:
        st.subheader("Q2 — Le Sud et les Territoires au-dessus de la moyenne")
        q2 = lire("q2_regions")
        moyenne = float(k["prevalence_diabete_pct"])
        q2["position"] = q2["diabete_pct"].apply(lambda v: "Au-dessus" if v > moyenne else "En dessous")
        barres = alt.Chart(q2).mark_bar(cornerRadiusEnd=4).encode(
            y=alt.Y("region:N", sort="-x", title=None),
            x=alt.X("diabete_pct:Q", title="Prévalence du diabète (%)", scale=alt.Scale(domain=[0, 21])),
            color=alt.Color("position:N", scale=alt.Scale(domain=["Au-dessus", "En dessous"], range=[BLEU, BLEU_PALE]),
                            legend=alt.Legend(title="Par rapport à l'ensemble", orient="bottom")),
            tooltip=[alt.Tooltip("region:N", title="Région"), alt.Tooltip("diabete_pct:Q", title="Prévalence (%)")],
        )
        repere = alt.Chart(pd.DataFrame({"x": [moyenne]})).mark_rule(color=GRIS, strokeDash=[4, 4]).encode(x="x:Q")
        st.altair_chart(barres + repere, use_container_width=True)
        etats = lire("q2_etats")
        colonnes = [c for c in ["nom_etat", "region", "diabete_pct", "repondants"] if c in etats.columns]
        with st.expander("Les 10 États les plus touchés"):
            st.dataframe(etats.sort_values("diabete_pct", ascending=False)[colonnes].head(10),
                         hide_index=True, use_container_width=True)

    gauche, droite = st.columns(2)

    with gauche:
        st.subheader("Q3 — Le risque se cumule")
        q3 = lire("q3_score").sort_values("nb_facteurs")
        cumul = alt.Chart(q3).mark_bar(color=BLEU, cornerRadiusEnd=4).encode(
            x=alt.X("nb_facteurs:O", title="Nombre de facteurs de risque cumulés", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("diabete_pct:Q", title="Prévalence du diabète (%)"),
            tooltip=[alt.Tooltip("nb_facteurs:O", title="Facteurs"), alt.Tooltip("diabete_pct:Q", title="Prévalence (%)")],
        )
        st.altair_chart(cumul, use_container_width=True)
        rr = lire("q3_facteurs")
        rr["facteur"] = rr["facteur"].map(lambda f: NOMS_FACTEURS.get(f, f))
        poids = alt.Chart(rr).mark_bar(color=BLEU, cornerRadiusEnd=4).encode(
            y=alt.Y("facteur:N", sort="-x", title=None),
            x=alt.X("risque_relatif:Q", title="Risque relatif (1 = aucun effet)"),
            tooltip=[alt.Tooltip("facteur:N", title="Facteur"), alt.Tooltip("risque_relatif:Q", title="Risque relatif", format=".2f")],
        ).properties(height=180)
        st.altair_chart(poids, use_container_width=True)

    with droite:
        st.subheader("Q4 — À âge égal, le revenu compte")
        q4 = lire("q4_age_revenu")
        ordre_ages = list(q4.sort_values("groupe_age")["tranche_age"].drop_duplicates())
        ordre_revenus = list(q4.sort_values("revenu")["tranche_revenu"].drop_duplicates())
        base = alt.Chart(q4).encode(
            x=alt.X("tranche_revenu:N", sort=ordre_revenus, title="Revenu annuel du ménage", axis=alt.Axis(labelAngle=-30)),
            y=alt.Y("tranche_age:N", sort=ordre_ages, title="Tranche d'âge (ans)"),
        )
        cases = base.mark_rect(stroke="white", strokeWidth=1).encode(
            color=alt.Color("diabete_pct:Q", scale=alt.Scale(range=["#eef5fe", "#84b9f3", "#257de0", "#0e3d7e"]),
                            legend=alt.Legend(title="Prévalence (%)")),
            tooltip=[alt.Tooltip("tranche_age:N", title="Âge"), alt.Tooltip("tranche_revenu:N", title="Revenu"),
                     alt.Tooltip("diabete_pct:Q", title="Prévalence (%)")],
        )
        seuil = float(q4["diabete_pct"].max()) * 0.55
        textes = base.mark_text(fontSize=10).encode(
            text=alt.Text("diabete_pct:Q", format=".1f"),
            color=alt.condition(alt.datum.diabete_pct > seuil, alt.value("white"), alt.value("#191919")),
        )
        st.altair_chart((cases + textes).properties(height=470), use_container_width=True)

# ---------------------------------------------------------------- évaluer un patient

with onglet_patient:
    p = parametres_modele()
    st.write("Saisissez les informations du patient.")

    with st.form("dossier"):
        c1, c2, c3 = st.columns(3)
        with c1:
            nom = st.text_input("Nom ou identifiant", "Patient anonyme")
            age = st.selectbox("Tranche d'âge", AGES, index=8)
            sexe = st.radio("Sexe", ["Homme", "Femme"], horizontal=True)
            imc = st.number_input("IMC", min_value=12.0, max_value=70.0, value=27.0, step=0.5)
            revenu = st.selectbox("Revenu du ménage", REVENUS + ["Ne sait pas / refus"], index=8)
        with c2:
            hypertension = st.checkbox("Hypertension diagnostiquée")
            cholesterol = st.checkbox("Cholestérol élevé")
            infarctus = st.checkbox("Antécédent d'infarctus")
            avc = st.checkbox("Antécédent d'AVC")
            fumeur = st.checkbox("A fumé au moins 100 cigarettes")
            activite = st.checkbox("Activité physique au cours des 30 derniers jours", value=True)
            couverture = st.checkbox("Couverture santé", value=True)
        with c3:
            sante = st.selectbox("Santé générale perçue", SANTE, index=2)
            education = st.selectbox("Niveau d'éducation", EDUCATION, index=3)
            jours_physique = st.slider("Jours de mauvaise santé physique (30 derniers jours)", 0, 30, 0)
            jours_mentale = st.slider("Jours de mauvaise santé mentale (30 derniers jours)", 0, 30, 0)
        envoyer = st.form_submit_button("Évaluer le risque", type="primary")

    if envoyer:
        dossier = {
            "id_dossier": f"APP-{uuid.uuid4().hex[:8]}", "nom": nom,
            "groupe_age": AGES.index(age) + 1, "sexe": 1 if sexe == "Homme" else 2, "imc": imc,
            "hypertension": int(hypertension), "cholesterol": int(cholesterol), "infarctus": int(infarctus),
            "avc": int(avc), "fumeur": int(fumeur), "activite_physique": int(activite),
            "couverture_sante": int(couverture),
            "revenu": REVENUS.index(revenu) + 1 if revenu in REVENUS else None,
            "education": EDUCATION.index(education) + 1, "sante_generale": SANTE.index(sante) + 1,
            "jours_sante_physique": jours_physique, "jours_sante_mentale": jours_mentale,
        }
        score_calcule, contributions = score_local(dossier, p)
        source = "calcul dans l'application"
        score = score_calcule

        if KAFKA:
            with st.spinner("Dossier envoyé dans Kafka, en attente du score de Spark Streaming…"):
                try:
                    resultat = score_kafka(dossier)
                except Exception as erreur:
                    resultat = None
                    st.warning(f"Kafka injoignable ({erreur}). Score calculé dans l'application.")
            if resultat:
                score = resultat["score"]
                source = f"Spark Streaming via Kafka, réponse en {fr(resultat['attente_s'])} s"
            else:
                st.warning("Pas de réponse de Spark Streaming dans le délai imparti.) veuillez reesayer plus tard.")

        st.divider()
        r1, r2 = st.columns([1, 2])
        with r1:
            st.metric("Score de risque", f"{fr(score)} / 100")
            n = niveau(score)
            if n == "élevé":
                st.error("Niveau **élevé** : un test de dépistage est recommandé.")
            elif n == "modéré":
                st.warning("Niveau **modéré** : cas limite, à discuter avec un professionnel de santé.")
            else:
                st.success("Niveau **faible** : pas d'alerte selon les informations disponibles.")
            st.caption(f"Source du score : {source}. Dossier {dossier['id_dossier']}.")
            st.caption("Le score sert à classer les profils ; ce n'est pas une probabilité réelle "
                       "(le modèle a été entraîné avec des classes rééquilibrées).")
        with r2:
            effets = pd.DataFrame({"variable": [NOMS_VARIABLES[v] for v in contributions],
                                   "effet": list(contributions.values())})
            effets = effets.reindex(effets["effet"].abs().sort_values(ascending=False).index).head(8)
            effets["sens"] = effets["effet"].apply(lambda e: "Augmente le risque" if e > 0 else "Diminue le risque")
            graphique = alt.Chart(effets).mark_bar(cornerRadiusEnd=4).encode(
                y=alt.Y("variable:N", sort=list(effets["variable"]), title=None,
                        axis=alt.Axis(labelOverlap=False, labelLimit=260)),
                x=alt.X("effet:Q", title="Contribution au score (échelle logit)"),
                color=alt.Color("sens:N", scale=alt.Scale(domain=["Augmente le risque", "Diminue le risque"],
                                                          range=[BLEU, BLEU_PALE]),
                                legend=alt.Legend(title=None, orient="bottom")),
                tooltip=[alt.Tooltip("variable:N", title="Variable"), alt.Tooltip("effet:Q", title="Contribution", format="+.2f")],
            ).properties(title="Ce qui pèse le plus dans ce score", height=320)
            st.altair_chart(graphique, use_container_width=True)

# ---------------------------------------------------------------- à propos

with onglet_projet:
    st.subheader("Le pipeline")
    st.markdown(
        """
- **Données** : enquête BRFSS 2015 du CDC, 441 456 répondants, 330 variables (19 retenues).
- **Stockage** : HDFS (cluster Docker, 2 workers), architecture médaillon Bronze / Silver / Gold, quarantaine des lignes rejetées.
- **Traitement** : Spark 3.5.3 sur YARN (nettoyage, 4 questions d'affaires, jointure, fonctions Window, cube).
- **Modèle** : régression logistique MLlib (Pipeline : imputation, standardisation), AUC 0,833, rappel 78,1 %.
- **Temps réel** : Kafka (KRaft) et Spark Structured Streaming, micro-lots de 5 s, reprise après panne par checkpoint.
- **Application** : Streamlit, image Docker publiée sur Docker Hub.
        """
    )
    st.subheader("Limites")
    st.markdown(
        """
- Données déclaratives d'une seule année ; prévalence et non incidence ; associations, pas causalités.
- Prévalences non pondérées ; modèle non validé cliniquement.
- Outil pédagogique : il ne remplace pas un avis médical.
        """
    )
    st.caption("github.com/BertholdNeville/pipeline-diabete")
