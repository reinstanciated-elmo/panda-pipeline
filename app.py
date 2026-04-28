import os
import uuid
import threading
import time
import io
import json
import random
import string
import re

import pandas as pd
from flask import Flask, render_template, request, jsonify, Response, send_file

app = Flask(__name__)
app.config["UPLOAD_FOLDER"] = "uploads"
app.config["OUTPUT_FOLDER"] = "outputs"

os.makedirs(app.config["UPLOAD_FOLDER"], exist_ok=True)
os.makedirs(app.config["OUTPUT_FOLDER"], exist_ok=True)

jobs: dict[str, dict] = {}

# ---------------------------------------------------------------------------
# Génération de données d'exemple
# ---------------------------------------------------------------------------

NOMS = ["Martin", "Bernard", "Dupont", "Thomas", "Robert", "", "Leroy", "Moreau", "Simon", "Laurent"]
PRENOMS = ["Jean", "Marie", "Pierre", "Sophie", "Al", "Michel", "Claire", "Lucas", "Emma", "Paul"]
RUES = ["rue de la Paix", "avenue Victor Hugo", "boulevard Haussmann", "place de la République", "impasse des Lilas"]
VILLES = ["Paris", "Lyon", "Marseille", "Toulouse", "Bordeaux", "Nantes", "Strasbourg"]


def generate_sample_data(n: int = 60) -> pd.DataFrame:
    rows = []
    for _ in range(n):
        nom = random.choice(NOMS)
        prenom = random.choice(PRENOMS)
        if random.random() < 0.2:
            adresse = f"rue sans numéro, {random.choice(VILLES)}"
        else:
            adresse = f"{random.randint(1, 200)} {random.choice(RUES)}, {random.choice(VILLES)}"
        rows.append({"nom": nom, "prenom": prenom, "adresse": adresse})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Étapes du pipeline
# ---------------------------------------------------------------------------

def step1_validate_nom(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Valide que le nom n'est pas vide et le formate en majuscules."""
    ok_mask = df["nom"].str.strip().str.len() > 0
    ok = df[ok_mask].copy()
    ko = df[~ok_mask].copy()
    ok["nom_formate"] = ok["nom"].str.strip().str.upper()
    ko["commentaire"] = "Étape 1 : nom vide ou invalide"
    return ok, ko


def step2_parse_adresse(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Extrait le numéro de rue et la ville depuis l'adresse."""
    def extract_numero(adresse: str) -> str | None:
        m = re.match(r"^(\d+)\s", adresse.strip())
        return m.group(1) if m else None

    df = df.copy()
    df["_numero"] = df["adresse"].apply(extract_numero)
    ok_mask = df["_numero"].notna()
    ok = df[ok_mask].copy()
    ko = df[~ok_mask].copy()

    ok["numero_rue"] = ok["_numero"].astype(int)
    ok["ville"] = ok["adresse"].str.split(",").str[-1].str.strip()
    ok = ok.drop(columns=["_numero"])
    ko = ko.drop(columns=["_numero"])
    ko["commentaire"] = "Étape 2 : numéro de rue absent de l'adresse"
    return ok, ko


def step3_generate_code_client(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Génère un code client (nécessite un prénom d'au moins 3 caractères)."""
    ok_mask = df["prenom"].str.strip().str.len() >= 3
    ok = df[ok_mask].copy()
    ko = df[~ok_mask].copy()

    def make_code(row: pd.Series) -> str:
        init_p = row["prenom"][0].upper()
        init_n = row["nom_formate"][0] if row.get("nom_formate") else row["nom"][0].upper()
        suffix = "".join(random.choices(string.digits, k=4))
        return f"{init_p}{init_n}-{suffix}"

    ok["code_client"] = ok.apply(make_code, axis=1)
    ko["commentaire"] = "Étape 3 : prénom trop court pour générer un code client"
    return ok, ko


# ---------------------------------------------------------------------------
# Pipeline principal
# ---------------------------------------------------------------------------

STEPS = [
    ("Chargement CSV",              None,                       "📥"),
    ("Validation du nom",           step1_validate_nom,         "🔤"),
    ("Analyse des adresses",        step2_parse_adresse,        "📍"),
    ("Génération des codes clients",step3_generate_code_client, "🪪"),
    ("Fusion & export Excel",       None,                       "📊"),
]


def emit(job: dict, event_type: str, **kwargs) -> None:
    job["events"].append({"type": event_type, **kwargs})


def run_pipeline(job_id: str, filepath: str) -> None:
    job = jobs[job_id]
    try:
        # -- Chargement --
        emit(job, "step_start", step=0, label=STEPS[0][0], icon=STEPS[0][2])
        df = pd.read_csv(filepath)
        df["commentaire"] = ""
        total = len(df)
        time.sleep(0.4)
        emit(job, "step_done", step=0, label=STEPS[0][0], ok=total, ko=0,
             detail=f"{total} lignes chargées")

        ko_frames: list[pd.DataFrame] = []
        df_current = df

        # -- Étapes 1‑3 --
        for i, (label, fn, icon) in enumerate(STEPS[1:4], start=1):
            emit(job, "step_start", step=i, label=label, icon=icon,
                 ok=len(df_current), ko=sum(len(k) for k in ko_frames))
            time.sleep(0.8)
            df_ok, df_ko = fn(df_current)
            ko_frames.append(df_ko)
            total_ko = sum(len(k) for k in ko_frames)
            emit(job, "step_done", step=i, label=label,
                 ok=len(df_ok), ko=total_ko,
                 detail=f"+{len(df_ko)} KO cette étape")
            df_current = df_ok
            time.sleep(0.3)

        # -- Fusion & export --
        emit(job, "step_start", step=4, label=STEPS[4][0], icon=STEPS[4][2],
             ok=len(df_current), ko=sum(len(k) for k in ko_frames))
        time.sleep(0.5)

        df_final = pd.concat([df_current] + ko_frames, ignore_index=True, sort=False)

        output_filename = f"result_{job_id}.xlsx"
        output_path = os.path.join(app.config["OUTPUT_FOLDER"], output_filename)
        with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
            df_final.to_excel(writer, sheet_name="Résultats", index=False)
            df_current.to_excel(writer, sheet_name="OK", index=False)
            pd.concat(ko_frames, ignore_index=True, sort=False).to_excel(
                writer, sheet_name="KO", index=False
            )

        final_ko = sum(len(k) for k in ko_frames)
        emit(job, "step_done", step=4, label=STEPS[4][0],
             ok=len(df_current), ko=final_ko,
             detail=f"Fichier Excel généré ({len(df_final)} lignes)")
        emit(job, "done",
             ok=len(df_current), ko=final_ko,
             filename=output_filename,
             message=f"Pipeline terminé : {len(df_current)} OK · {final_ko} KO")
        job["status"] = "done"

    except Exception as exc:
        emit(job, "error", message=str(exc))
        job["status"] = "error"
    finally:
        try:
            os.remove(filepath)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Routes Flask
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    return render_template("index.html", steps=[{"label": s[0], "icon": s[2]} for s in STEPS])


@app.route("/generate-csv")
def generate_csv():
    df = generate_sample_data(60)
    buf = io.StringIO()
    df.to_csv(buf, index=False)
    buf.seek(0)
    return Response(
        buf.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=donnees_exemple.csv"},
    )


@app.route("/upload", methods=["POST"])
def upload():
    if "file" not in request.files:
        return jsonify({"error": "Aucun fichier fourni"}), 400
    f = request.files["file"]
    if f.filename == "":
        return jsonify({"error": "Nom de fichier vide"}), 400

    job_id = str(uuid.uuid4())
    filepath = os.path.join(app.config["UPLOAD_FOLDER"], f"{job_id}.csv")
    f.save(filepath)

    jobs[job_id] = {"status": "running", "events": []}
    t = threading.Thread(target=run_pipeline, args=(job_id, filepath), daemon=True)
    t.start()
    return jsonify({"job_id": job_id})


@app.route("/stream/<job_id>")
def stream(job_id: str):
    if job_id not in jobs:
        return jsonify({"error": "Job introuvable"}), 404

    def generate():
        job = jobs[job_id]
        idx = 0
        while True:
            while idx < len(job["events"]):
                yield f"data: {json.dumps(job['events'][idx])}\n\n"
                idx += 1
            if job["status"] in ("done", "error"):
                break
            time.sleep(0.05)

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.route("/download/<filename>")
def download(filename: str):
    # Sécurité : pas de traversée de répertoire
    safe = os.path.basename(filename)
    filepath = os.path.join(app.config["OUTPUT_FOLDER"], safe)
    if not os.path.exists(filepath):
        return jsonify({"error": "Fichier introuvable"}), 404
    return send_file(filepath, as_attachment=True)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, debug=True, threaded=True)
