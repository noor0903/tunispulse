"""TunisPulse - dashboard : indicateurs, carte, alertes, prévisions, contrôle du simulateur, santé du pipeline."""
import html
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
COL = {"fluide": "#34d399", "dense": "#fbbf24", "saturé": "#f87171"}
G_COL = {"haute": "#f87171", "moyenne": "#fbbf24", "basse": "#94a3b8"}
TYPES = {"accident": ("🚗", "Accident"), "local_event": ("🎉", "Événement local"),
         "pollution": ("🌫️", "Pollution"), "sensor_fault": ("🔧", "Capteur en panne")}
SCENARIOS = {"Accident": "accident", "Pluie": "rain", "Pollution": "pollution",
             "Capteur en panne": "sensor_fault", "Événement local": "local_event"}
PANNES = {"valeurs manquantes": "null", "valeur figée": "frozen", "valeur aberrante": "outlier"}

st.set_page_config(page_title="TunisPulse", page_icon="📡", layout="wide")
st.markdown("""
<style>
[data-stale="true"]{opacity:1 !important; transition:none !important;}
.block-container{padding-top:1.4rem; max-width:1400px;}
header[data-testid="stHeader"]{background:transparent;}
[data-testid="stMetric"]{background:#121a2b; border:1px solid #1f2a44; border-radius:14px; padding:14px 18px;}
[data-testid="stMetricLabel"] p{color:#8ea0c0; font-size:.75rem; text-transform:uppercase; letter-spacing:.06em;}
[data-testid="stMetricValue"]{font-size:1.75rem; font-weight:700;}
[data-testid="stSidebar"]{border-right:1px solid #1f2a44;}
h2,h3{font-weight:700 !important;}
.tp-hero{display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px;
  background:linear-gradient(120deg,#0f2a43 0%,#123a5a 55%,#0e5a66 100%); border:1px solid #1f3b5c;
  border-radius:18px; padding:20px 26px; margin-bottom:18px;}
.tp-hero h1{margin:0; font-size:2rem; letter-spacing:-.02em; color:#fff; padding:0;}
.tp-hero p{margin:4px 0 0 0; color:#a9c4de; font-size:.95rem;}
.tp-pill{display:inline-flex; align-items:center; gap:8px; background:rgba(0,0,0,.28); border:1px solid rgba(255,255,255,.15);
  border-radius:999px; padding:7px 14px; color:#e6edf7; font-size:.85rem;}
.tp-dot{width:9px; height:9px; border-radius:50%; background:#34d399; box-shadow:0 0 0 0 rgba(52,211,153,.7); animation:tp-pulse 1.8s infinite;}
@keyframes tp-pulse{0%{box-shadow:0 0 0 0 rgba(52,211,153,.6);}70%{box-shadow:0 0 0 9px rgba(52,211,153,0);}100%{box-shadow:0 0 0 0 rgba(52,211,153,0);}}
.tp-title{font-size:.8rem; text-transform:uppercase; letter-spacing:.09em; color:#8ea0c0; margin:22px 0 8px 0; font-weight:600;}
.tp-scroll{max-height:400px; overflow-y:auto; padding-right:4px;}
.tp-alert{background:#121a2b; border:1px solid #1f2a44; border-left:5px solid var(--c); border-radius:12px;
  padding:11px 14px; margin-bottom:9px;}
.tp-alert .top{display:flex; justify-content:space-between; align-items:center; gap:8px;}
.tp-alert .name{font-weight:600; color:#e6edf7;}
.tp-alert .meta{color:#8ea0c0; font-size:.82rem; margin-top:3px;}
.tp-badge{font-size:.7rem; font-weight:700; text-transform:uppercase; letter-spacing:.05em; padding:3px 9px;
  border-radius:999px; background:color-mix(in srgb, var(--c) 18%, transparent); color:var(--c); border:1px solid var(--c);}
.tp-empty{background:#0f2a22; border:1px solid #1d5c46; color:#8ee6c0; border-radius:12px; padding:16px 18px;}
</style>
""", unsafe_allow_html=True)

zones = pd.DataFrame(json.loads(ZONES_FILE.read_text(encoding="utf-8"))["zones"])
zones = zones.rename(columns={"name": "zone"})[["zone", "lat", "lon", "capacity", "free_flow_kmh"]]

# ------------------------------------------------------------------ barre latérale
with st.sidebar:
    st.markdown("### 📡 TunisPulse")
    st.caption("Grand Tunis · trafic et air")
    st.markdown("<div class='tp-title'>Affichage</div>", unsafe_allow_html=True)
    auto = st.checkbox("Rafraîchir automatiquement", value=True, key="auto")
    every = st.slider("Toutes les (secondes)", 3, 30, 5)
    osm = st.checkbox("Fond de carte (OpenStreetMap)", value=False, key="osm",
                      help="Décochez si la carte reste vide : un schéma simple s'affiche à la place.")

    st.markdown("<div class='tp-title'>Panneau de contrôle</div>", unsafe_allow_html=True)
    st.caption("Le simulateur (producer.py) doit tourner pour recevoir les commandes.")
    sc_label = st.selectbox("Scénario", list(SCENARIOS), key="sc")
    sc_zone = st.selectbox("Zone", list(zones.zone), key="sc_zone")
    sc_duration = st.slider("Durée (minutes simulées)", 5, 60, 15, key="sc_dur")
    sc_params = {}
    if SCENARIOS[sc_label] == "sensor_fault":
        sc_params = {"mode": PANNES[st.selectbox("Type de panne", list(PANNES), key="sc_mode")]}
    if st.button("Injecter le scénario", type="primary", key="btn_inject", width="stretch"):
        try:
            send_control({"scenario": SCENARIOS[sc_label], "zone": sc_zone,
                          "duration_min": sc_duration, "params": sc_params})
            st.toast(f"Commande envoyée : {sc_label} à {sc_zone} ({sc_duration} min)")
        except Exception as e:
            st.error(f"Envoi impossible : {e}")
    st.markdown("---")
    new_rate = st.slider("Débit du simulateur (messages/seconde)", 5, 200, 10, key="rate_val")
    if st.button("Appliquer le débit", key="btn_rate", width="stretch"):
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
    if df.empty or "ts" not in df.columns:
        return pd.DataFrame()
    df["ts"] = pd.to_datetime(df["ts"])
    df["target_ts"] = pd.to_datetime(df["target_ts"])
    return df.sort_values("ts")


def style_level(df, col):
    """Colore la colonne de niveau (compatible anciennes et nouvelles versions de pandas)."""
    def paint(v):
        c = COL.get(v)
        return f"background-color:{c}33; color:{c}; font-weight:600" if c else ""
    sty = df.style
    return (sty.map if hasattr(sty, "map") else sty.applymap)(paint, subset=[col] if isinstance(col, str) else col)


def section(title):
    st.markdown(f"<div class='tp-title'>{html.escape(title)}</div>", unsafe_allow_html=True)


def draw_map(data, use_osm):
    data = data.assign(taille=data.congestion * 40 + 16)
    hover = {"avg_speed_kmh": ":.0f", "vehicle_count": True, "pm25": ":.1f", "taille": False,
             "lat": False, "lon": False, "congestion": ":.0%", "niveau": False}
    cmap = {n: COL[n] for n in LEVELS}
    order = {"niveau": LEVELS}
    if use_osm:
        plot = getattr(px, "scatter_map", None) or px.scatter_mapbox
        fig = plot(data, lat="lat", lon="lon", color="niveau", size="taille", size_max=30,
                   color_discrete_map=cmap, category_orders=order, hover_name="zone",
                   hover_data=hover, zoom=10.3, height=470)
        style = "carto-darkmatter"
        fig.update_layout(**({"map_style": style} if hasattr(px, "scatter_map") else {"mapbox_style": style}))
        fig.update_layout(margin=dict(l=0, r=0, t=0, b=0))
    else:   # schéma simple, sans fond de carte (fonctionne partout)
        fig = px.scatter(data, x="lon", y="lat", color="niveau", size="taille", size_max=30, text="zone",
                         color_discrete_map=cmap, category_orders=order, hover_name="zone",
                         hover_data=hover, height=470)
        fig.update_traces(textposition="top center", textfont=dict(color="#c9d6ea", size=11),
                          marker=dict(line=dict(width=1.5, color="#0b1220"), opacity=.92))
        fig.update_xaxes(visible=False)
        fig.update_yaxes(visible=False, scaleanchor="x")
        fig.update_layout(margin=dict(l=0, r=0, t=0, b=0))
    fig.update_layout(template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="#0f1626",
                      legend=dict(title="", orientation="h", y=1.04, x=0))
    return fig


def alert_cards(al):
    parts = []
    for r in al.head(15).itertuples():
        g = str(r.gravite) if pd.notna(r.gravite) else "basse"
        c = G_COL.get(g, "#94a3b8")
        icon, label = TYPES.get(r.type, ("⚠️", str(r.type)))
        det = []
        if pd.notna(r.speed_kmh):
            det.append(f"{float(r.speed_kmh):.0f} km/h")
        if pd.notna(r.vehicle_count):
            det.append(f"{float(r.vehicle_count):.0f} véhicules")
        if pd.notna(r.pm25):
            det.append(f"PM2.5 {float(r.pm25):.0f}")
        parts.append(
            f"<div class='tp-alert' style='--c:{c}'><div class='top'>"
            f"<span class='name'>{icon} {html.escape(label)} · {html.escape(str(r.zone))}</span>"
            f"<span class='tp-badge'>{html.escape(g)}</span></div>"
            f"<div class='meta'>{html.escape(str(r.ts))}" + (" · " + " · ".join(det) if det else "") + "</div></div>")
    return "<div class='tp-scroll'>" + "".join(parts) + "</div>"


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
    st.markdown(
        "<div class='tp-hero'><div><h1>TunisPulse</h1>"
        "<p>Supervision temps réel du trafic et de la qualité de l'air du Grand Tunis</p></div>"
        f"<div class='tp-pill'><span class='tp-dot'></span>EN DIRECT · {html.escape(str(last_seen))}</div></div>",
        unsafe_allow_html=True)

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

    # ---- carte et tableau
    left, right = st.columns([3, 2])
    with left:
        section("Carte des zones")
        st.plotly_chart(draw_map(data, osm), width="stretch", key="carte")
    with right:
        section("État des zones")
        view = data[["zone", "niveau", "avg_speed_kmh", "vehicle_count", "pm25"]].rename(columns={
            "avg_speed_kmh": "vitesse (km/h)", "vehicle_count": "véhicules", "pm25": "PM2.5"})
        view = view.sort_values("niveau", key=lambda s: s.map({"saturé": 0, "dense": 1, "fluide": 2}))
        st.dataframe(style_level(view, "niveau"), width="stretch", hide_index=True, height=470,
                     column_config={"vitesse (km/h)": st.column_config.NumberColumn(format="%.0f"),
                                    "véhicules": st.column_config.NumberColumn(format="%.0f"),
                                    "PM2.5": st.column_config.NumberColumn(format="%.1f")})

    # ---- alertes + prévision côte à côte
    col_a, col_p = st.columns([2, 3])
    with col_a:
        section("Alertes récentes")
        try:
            alert_rows = last_messages("alerts", 60)
        except Exception as e:
            alert_rows = []
            st.error(f"Impossible de lire le topic « alerts » : {e}")
        if not alert_rows:
            st.markdown("<div class='tp-empty'>✅ Aucune alerte pour le moment.</div>", unsafe_allow_html=True)
        else:
            al = pd.DataFrame(alert_rows)
            for c in ["gravite", "speed_kmh", "vehicle_count", "pm25"]:
                if c not in al:
                    al[c] = None
            al = al.iloc[::-1].reset_index(drop=True)          # les plus récentes (arrivées en dernier) en premier
            n = al.type.value_counts()
            a1, a2 = st.columns(2)
            a1.metric("Accidents", int(n.get("accident", 0)))
            a2.metric("Capteurs en panne", int(n.get("sensor_fault", 0)))
            a3, a4 = st.columns(2)
            a3.metric("Événements locaux", int(n.get("local_event", 0)))
            a4.metric("Pollution", int(n.get("pollution", 0)))
            st.markdown("<div style='height:10px'></div>" + alert_cards(al), unsafe_allow_html=True)

    with col_p:
        section("Prévision de congestion à +15 min")
        preds = load_predictions()
        if preds.empty:
            st.info("Pas encore de prédictions. Lancez le job de scoring (stream_score.py) puis le simulateur "
                    "(il faut environ 30 minutes simulées d'historique).")
        else:
            last = preds.drop_duplicates("zone", keep="last").copy()
            k1, k2 = st.columns(2)
            k1.metric("Saturées maintenant", int((last.level_now == 2).sum()))
            k2.metric("Saturées dans 15 min", int((last.level_pred_15 == 2).sum()))
            zone_sel = st.selectbox("Zone", sorted(preds.zone.unique()), key="zone_sel")
            z = preds[preds.zone == zone_sel].tail(120)
            fig2 = go.Figure()
            fig2.add_hrect(y0=0, y1=0.3, fillcolor=COL["fluide"], opacity=.07, line_width=0)
            fig2.add_hrect(y0=0.3, y1=0.6, fillcolor=COL["dense"], opacity=.07, line_width=0)
            fig2.add_hrect(y0=0.6, y1=1, fillcolor=COL["saturé"], opacity=.07, line_width=0)
            fig2.add_trace(go.Scatter(x=z.ts, y=z.cong_now, name="réelle",
                                      line=dict(color="#22d3ee", width=2.5)))
            fig2.add_trace(go.Scatter(x=z.target_ts, y=z.cong_pred_15, name="prévue (+15 min)",
                                      line=dict(color="#fbbf24", width=2.5, dash="dot")))
            fig2.update_layout(template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                               height=330, yaxis=dict(range=[0, 1], title="congestion", gridcolor="#1f2a44"),
                               xaxis=dict(gridcolor="#1f2a44"), margin=dict(l=0, r=0, t=10, b=0),
                               legend=dict(orientation="h", y=1.12, x=0))
            st.plotly_chart(fig2, width="stretch", key="courbe")
            last["tendance"] = [("↗ hausse" if p - q > 0.05 else "↘ baisse" if p - q < -0.05 else "→ stable")
                                for q, p in zip(last.cong_now, last.cong_pred_15)]
            last["maintenant"] = [LEVELS[int(x)] for x in last.level_now]
            last["dans 15 min"] = [LEVELS[int(x)] for x in last.level_pred_15]
            st.dataframe(style_level(last[["zone", "maintenant", "dans 15 min", "tendance"]],
                                     ["maintenant", "dans 15 min"]),
                         width="stretch", hide_index=True, height=250)

    # ---- santé du pipeline
    section("Santé du pipeline")
    h1, h2 = st.columns(2)
    with h1:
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