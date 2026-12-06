"""TunisPulse - dashboard : indicateurs, carte, alertes, prévisions, contrôle du simulateur, santé du pipeline."""
import json
import subprocess
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from kafka_io import last_messages, send_control, topic_stats

ROOT = Path(__file__).resolve().parent.parent
ZONES_FILE = ROOT / "simulator" / "zones.json"
PRED_DIR = ROOT / "data" / "predictions"
LEVELS = ["fluide", "dense", "saturé"]
TYPES = {"accident": "🚗 accident", "local_event": "🎉 événement local",
         "pollution": "🌫️ pollution", "sensor_fault": "🔧 capteur en panne"}
GRAVITE = {"haute": "🔴 haute", "moyenne": "🟠 moyenne", "basse": "⚪ basse"}
SCENARIOS = {"Accident": "accident", "Pluie": "rain", "Pollution": "pollution",
             "Capteur en panne": "sensor_fault", "Événement local": "local_event"}
PANNES = {"valeurs manquantes": "null", "valeur figée": "frozen", "valeur aberrante": "outlier"}
COULEURS = ["#2ca02c", "#f2c500", "#d62728"]

st.set_page_config(page_title="TunisPulse", layout="wide")
st.title("TunisPulse")
st.caption("Supervision temps réel du trafic et de la qualité de l'air du Grand Tunis")
# empêche Streamlit de griser la page pendant un rafraîchissement
st.markdown("<style>[data-stale=\"true\"]{opacity:1 !important; transition:none !important;}</style>",
            unsafe_allow_html=True)

zones = pd.DataFrame(json.loads(ZONES_FILE.read_text(encoding="utf-8"))["zones"])
zones = zones.rename(columns={"name": "zone"})[["zone", "lat", "lon", "capacity", "free_flow_kmh"]]

# ------------------------------------------------------------------ barre latérale
with st.sidebar:
    st.header("Affichage")
    auto = st.checkbox("Rafraîchir automatiquement", value=True, key="auto")
    every = st.slider("Toutes les (secondes)", 3, 30, 5)
    osm = st.checkbox("Fond de carte OpenStreetMap", value=True, key="osm",
                      help="Décochez si la carte reste vide : un schéma simple s'affiche à la place.")

    st.divider()
    st.header("Panneau de contrôle")
    st.caption("Le simulateur (producer.py) doit tourner pour recevoir les commandes.")
    sc_label = st.selectbox("Scénario", list(SCENARIOS), key="sc")
    sc_zone = st.selectbox("Zone", list(zones.zone), key="sc_zone")
    sc_duration = st.slider("Durée (minutes simulées)", 5, 60, 15, key="sc_dur")
    sc_params = {}
    if SCENARIOS[sc_label] == "sensor_fault":
        sc_params = {"mode": PANNES[st.selectbox("Type de panne", list(PANNES), key="sc_mode")]}
    if st.button("Injecter le scénario", type="primary", key="btn_inject"):
        try:
            send_control({"scenario": SCENARIOS[sc_label], "zone": sc_zone,
                          "duration_min": sc_duration, "params": sc_params})
            st.toast(f"Commande envoyée : {sc_label} à {sc_zone} ({sc_duration} min)")
        except Exception as e:
            st.error(f"Envoi impossible : {e}")
    st.markdown("---")
    new_rate = st.slider("Débit du simulateur (messages/seconde)", 5, 200, 20, key="rate_val")
    if st.button("Appliquer le débit", key="btn_rate"):
        try:
            send_control({"rate": new_rate})
            st.toast(f"Débit réglé à {new_rate} messages/s")
        except Exception as e:
            st.error(f"Envoi impossible : {e}")


# ------------------------------------------------------------------ fonctions
def latest_per_zone(rows, needed):
    """Dernière mesure VALIDE de chaque zone (on ignore les valeurs nulles ou aberrantes)."""
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    for c in needed:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.dropna(subset=needed)
    if "avg_speed_kmh" in df:
        df = df[df.avg_speed_kmh < 200]
    return df.drop_duplicates("zone", keep="last")      # messages en ordre d'arrivée : on garde le dernier arrivé


@st.cache_data(ttl=3)
def load_predictions():
    try:
        df = pd.read_parquet(PRED_DIR)
    except Exception:
        return pd.DataFrame()
    df["ts"] = pd.to_datetime(df["ts"])
    df["target_ts"] = pd.to_datetime(df["target_ts"])
    return df.sort_values("ts")


def draw_map(data, use_osm):
    data = data.assign(taille=data.congestion * 40 + 14, etat=data.niveau)
    hover = {"avg_speed_kmh": True, "vehicle_count": True, "pm25": True, "taille": False,
             "lat": False, "lon": False, "congestion": ":.0%", "etat": False}
    scale = [[0, COULEURS[0]], [0.5, COULEURS[1]], [1, COULEURS[2]]]
    if use_osm:
        plot = getattr(px, "scatter_map", None) or px.scatter_mapbox
        fig = plot(data, lat="lat", lon="lon", color="congestion", size="taille", size_max=30,
                   color_continuous_scale=scale, range_color=(0, 1), hover_name="zone",
                   hover_data=hover, zoom=10.3, height=480)
        if hasattr(px, "scatter_map"):
            fig.update_layout(map_style="open-street-map")
        else:
            fig.update_layout(mapbox_style="open-street-map")
        fig.update_layout(margin=dict(l=0, r=0, t=0, b=0))
    else:   # schéma simple, sans fond de carte (fonctionne partout)
        fig = px.scatter(data, x="lon", y="lat", color="congestion", size="taille", size_max=30, text="zone",
                         color_continuous_scale=scale, range_color=(0, 1), hover_name="zone",
                         hover_data=hover, height=480)
        fig.update_traces(textposition="top center")
        fig.update_xaxes(title="longitude", showgrid=True)
        fig.update_yaxes(title="latitude", showgrid=True, scaleanchor="x")
        fig.update_layout(margin=dict(l=0, r=0, t=10, b=0))
    return fig


# ------------------------------------------------------------------ partie « en direct » (se rafraîchit seule)
@st.fragment(run_every=(every if auto else None))
def live():
    try:
        traffic = latest_per_zone(last_messages("traffic", 300), ["vehicle_count", "avg_speed_kmh"])
        air = latest_per_zone(last_messages("air_quality", 300), ["pm25"])
    except Exception as e:
        st.error(f"Impossible de lire Kafka : {e}")
        return
    if traffic.empty:
        st.warning("Aucune donnée de trafic récente. Lancez le simulateur.")
        return

    last_seen = traffic.ts.iloc[-1]          # dernière mesure arrivée
    data = zones.merge(traffic[["zone", "ts", "vehicle_count", "avg_speed_kmh"]], on="zone", how="inner")
    data = data.merge(air[["zone", "pm25"]], on="zone", how="left")
    data["congestion"] = (1 - data.avg_speed_kmh / data.free_flow_kmh).clip(0, 1)
    data["niveau"] = [LEVELS[min(int(c >= 0.3) + int(c >= 0.6), 2)] for c in data.congestion]

    # ---- indicateurs
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Zones actives", f"{len(data)} / {len(zones)}")
    c2.metric("Vitesse moyenne", f"{data.avg_speed_kmh.mean():.0f} km/h")
    c3.metric("Congestion moyenne", f"{data.congestion.mean():.0%}")
    c4.metric("PM2.5 moyen", f"{data.pm25.mean():.1f} µg/m³" if data.pm25.notna().any() else "n/d")
    c5.metric("Zones saturées", int((data.niveau == "saturé").sum()))
    st.caption(f"Dernière mesure : {last_seen} (heure simulée)")

    # ---- carte et tableau
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Carte des zones")
        st.plotly_chart(draw_map(data, osm), width="stretch", key="carte")
    with right:
        st.subheader("État des zones")
        view = data[["zone", "niveau", "avg_speed_kmh", "vehicle_count", "pm25"]].rename(columns={
            "avg_speed_kmh": "vitesse (km/h)", "vehicle_count": "véhicules", "pm25": "PM2.5"})
        st.dataframe(view.sort_values("niveau", key=lambda s: s.map({"saturé": 0, "dense": 1, "fluide": 2})),
                     width="stretch", hide_index=True, height=480)

    # ---- alertes récentes
    st.divider()
    st.header("Alertes récentes")
    try:
        alert_rows = last_messages("alerts", 60)
    except Exception as e:
        alert_rows = []
        st.error(f"Impossible de lire le topic « alerts » : {e}")
    if not alert_rows:
        st.success("Aucune alerte pour le moment.")
    else:
        al = pd.DataFrame(alert_rows)
        for c in ["gravite", "speed_kmh", "vehicle_count", "pm25"]:
            if c not in al:
                al[c] = None
        al = al.iloc[::-1].reset_index(drop=True)          # les plus récentes (arrivées en dernier) en premier
        n = al.type.value_counts()
        a1, a2, a3, a4 = st.columns(4)
        a1.metric("Accidents", int(n.get("accident", 0)))
        a2.metric("Événements locaux", int(n.get("local_event", 0)))
        a3.metric("Pollution", int(n.get("pollution", 0)))
        a4.metric("Capteurs en panne", int(n.get("sensor_fault", 0)))
        view = pd.DataFrame({
            "heure": al.ts, "zone": al.zone, "type": al.type.map(TYPES).fillna(al.type),
            "gravité": al.gravite.map(GRAVITE).fillna(al.gravite),
            "vitesse (km/h)": al.speed_kmh, "véhicules": al.vehicle_count, "PM2.5": al.pm25})
        st.dataframe(view, width="stretch", hide_index=True, height=300)

    # ---- prévision à +15 min
    st.divider()
    st.header("Prévision de congestion à +15 min")
    preds = load_predictions()
    if preds.empty:
        st.info("Pas encore de prédictions. Lancez le job de scoring (stream_score.py) puis le simulateur "
                "(il faut environ 30 minutes simulées d'historique).")
    else:
        last = preds.drop_duplicates("zone", keep="last").copy()
        last["tendance"] = [("↗ hausse" if p - q > 0.05 else "↘ baisse" if p - q < -0.05 else "→ stable")
                            for q, p in zip(last.cong_now, last.cong_pred_15)]
        last["maintenant"] = [LEVELS[int(x)] for x in last.level_now]
        last["dans 15 min"] = [LEVELS[int(x)] for x in last.level_pred_15]
        k1, k2 = st.columns(2)
        k1.metric("Zones saturées maintenant", int((last.level_now == 2).sum()))
        k2.metric("Zones saturées prévues dans 15 min", int((last.level_pred_15 == 2).sum()))
        cl, cr = st.columns([3, 2])
        with cl:
            zone_sel = st.selectbox("Zone", sorted(preds.zone.unique()), key="zone_sel")
            z = preds[preds.zone == zone_sel].tail(120)
            fig2 = go.Figure()
            fig2.add_trace(go.Scatter(x=z.ts, y=z.cong_now, name="réelle", line=dict(color="#222", width=2)))
            fig2.add_trace(go.Scatter(x=z.target_ts, y=z.cong_pred_15, name="prévue (+15 min)",
                                      line=dict(color="#1b9e77", width=2, dash="dot")))
            fig2.add_hline(y=0.3, line_dash="dash", line_color="#f2c500", annotation_text="dense")
            fig2.add_hline(y=0.6, line_dash="dash", line_color="#d62728", annotation_text="saturé")
            fig2.update_layout(height=380, yaxis=dict(range=[0, 1], title="indice de congestion"),
                               margin=dict(l=0, r=0, t=10, b=0), legend=dict(orientation="h", y=1.1))
            st.plotly_chart(fig2, width="stretch", key="courbe")
        with cr:
            st.markdown("**Prévision par zone**")
            st.dataframe(last[["zone", "maintenant", "dans 15 min", "tendance"]],
                         width="stretch", hide_index=True, height=380)

    # ---- santé du pipeline
    st.divider()
    st.header("Santé du pipeline")
    h1, h2 = st.columns(2)
    with h1:
        st.markdown("**Conteneurs Docker**")
        try:
            out = subprocess.run(["docker", "ps", "--format", "{{.Names}}|{{.Status}}"], capture_output=True,
                                 text=True, timeout=8).stdout
            cont = [l.split("|", 1) for l in out.splitlines() if l.startswith("tp-")]
            if cont:
                st.dataframe(pd.DataFrame([{"conteneur": nom, "état": ("✅ " if "Up" in etat else "❌ ") + etat}
                                           for nom, etat in cont]), width="stretch", hide_index=True)
            else:
                st.warning("Aucun conteneur tp-* en cours d'exécution.")
        except Exception:
            st.info("État Docker indisponible depuis ce dashboard.")
        files = list(PRED_DIR.glob("part-*.parquet")) if PRED_DIR.exists() else []
        if files:
            age = time.time() - max(f.stat().st_mtime for f in files)
            if age < 60:
                st.success(f"Job de scoring actif (dernier lot écrit il y a {age:.0f} s)")
            else:
                st.warning(f"Job de scoring inactif (dernier lot il y a {age / 60:.0f} min)")
        else:
            st.warning("Job de scoring : aucune sortie trouvée (lancez stream_score.py).")
    with h2:
        st.markdown("**Topics Kafka**")
        try:
            stats = topic_stats(["traffic", "air_quality", "weather", "alerts", "control"])
            rows_h = []
            for t, v in stats.items():
                age = None if v["last"] is None else time.time() - v["last"]
                etat = "—" if age is None else ("✅ actif" if age < 30 else "⚠️ silencieux")
                rows_h.append({"topic": t, "messages": v["messages"],
                               "dernier message": "jamais" if age is None else f"il y a {age:.0f} s",
                               "état": etat})
            st.dataframe(pd.DataFrame(rows_h), width="stretch", hide_index=True)
        except Exception as e:
            st.error(f"Kafka injoignable : {e}")


live()