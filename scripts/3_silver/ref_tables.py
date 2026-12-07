import os
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as pds
from deltalake import DeltaTable, write_deltalake
from dotenv import load_dotenv

PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
load_dotenv(PROJECT_DIR / ".env")

SO = {
    "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT_URL"],
    "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"],
    "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
    "AWS_REGION": os.environ.get("S3_REGION", "us-east-1"),
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    "timeout": "600s",
}
SILVER_URI = "s3://oceanpulse-silver/fishing_silver"
REF_GEAR_URI = "s3://oceanpulse-silver/ref_geartype"
REF_FLAG_URI = "s3://oceanpulse-silver/ref_flags"

# ---------------- ref_geartype ----------------
GEAR = {
    "trawlers":           ("Chaluts", "Engins traînants"),
    "dredge_fishing":     ("Dragues", "Engins traînants"),
    "drifting_longlines": ("Palangres dérivantes", "Palangres"),
    "set_longlines":      ("Palangres fixes", "Palangres"),
    "purse_seines":       ("Sennes coulissantes", "Sennes"),
    "tuna_purse_seines":  ("Sennes coulissantes à thon", "Sennes"),
    "other_purse_seines": ("Autres sennes coulissantes", "Sennes"),
    "seiners":            ("Senneurs", "Sennes"),
    "other_seines":       ("Autres sennes", "Sennes"),
    "set_gillnets":       ("Filets maillants fixes", "Filets"),
    "fixed_gear":         ("Engins fixes", "Engins fixes"),
    "pots_and_traps":     ("Casiers et pièges", "Engins fixes"),
    "pole_and_line":      ("Canne et ligne", "Lignes"),
    "trollers":           ("Lignes de traîne", "Lignes"),
    "squid_jigger":       ("Turluttes à calmar", "Lignes"),
    "fishing":            ("Pêche (non classifié)", "Non classifié"),
}

gear_csv = pd.read_csv(PROJECT_DIR / "exploration" / "results" / "05_activity_by_gear.csv")
known_gears = sorted(gear_csv["geartype"].dropna().unique())
missing_g = [g for g in known_gears if g not in GEAR]
if missing_g:
    raise SystemExit(f"Gear types without mapping: {missing_g}")

ref_gear = pd.DataFrame(
    [{"geartype": g, "geartype_label_fr": GEAR[g][0], "gear_category": GEAR[g][1]}
     for g in known_gears])

# ---------------- ref_flags ----------------
COUNTRY = {
    "CHN": "Chine", "TWN": "Taïwan", "ESP": "Espagne", "ITA": "Italie",
    "RUS": "Russie", "NOR": "Norvège", "KOR": "Corée du Sud", "JPN": "Japon",
    "USA": "États-Unis", "FRA": "France", "GBR": "Royaume-Uni", "PRT": "Portugal",
    "IDN": "Indonésie", "BRA": "Brésil", "DEU": "Allemagne", "HRV": "Croatie",
    "GRC": "Grèce", "TUR": "Turquie", "MEX": "Mexique", "ARG": "Argentine",
    "CHL": "Chili", "PER": "Pérou", "ECU": "Équateur", "VNM": "Viêt Nam",
    "THA": "Thaïlande", "MYS": "Malaisie", "PHL": "Philippines", "IND": "Inde",
    "CAN": "Canada", "DNK": "Danemark", "NLD": "Pays-Bas", "BEL": "Belgique",
    "IRL": "Irlande", "ISL": "Islande", "FRO": "Îles Féroé", "SWE": "Suède",
    "FIN": "Finlande", "POL": "Pologne", "EST": "Estonie", "LVA": "Lettonie",
    "LTU": "Lituanie", "NZL": "Nouvelle-Zélande", "AUS": "Australie",
    "ZAF": "Afrique du Sud", "NAM": "Namibie", "MAR": "Maroc", "TUN": "Tunisie",
    "DZA": "Algérie", "EGY": "Égypte", "SEN": "Sénégal", "GHA": "Ghana",
    "PAN": "Panama", "BLZ": "Belize", "VUT": "Vanuatu", "FJI": "Fidji",
    "PNG": "Papouasie-Nouvelle-Guinée", "UKR": "Ukraine", "ROU": "Roumanie",
    "BGR": "Bulgarie", "MLT": "Malte", "CYP": "Chypre", "SVN": "Slovénie",
    "ALB": "Albanie", "MNE": "Monténégro", "LBY": "Libye", "ISR": "Israël",
    "LBN": "Liban", "SYR": "Syrie", "PRK": "Corée du Nord", "HKG": "Hong Kong",
    "SGP": "Singapour", "URY": "Uruguay", "COL": "Colombie", "VEN": "Venezuela",
    "CUB": "Cuba", "SLV": "Salvador", "GTM": "Guatemala", "HND": "Honduras",
    "NIC": "Nicaragua", "CRI": "Costa Rica", "BHS": "Bahamas", "BRB": "Barbade",
    "ATG": "Antigua-et-Barbuda", "KNA": "Saint-Christophe-et-Niévès",
    "VCT": "Saint-Vincent-et-les-Grenadines", "LCA": "Sainte-Lucie",
    "TTO": "Trinité-et-Tobago", "JAM": "Jamaïque", "DOM": "République dominicaine",
    "MUS": "Maurice", "SYC": "Seychelles", "MDV": "Maldives", "LKA": "Sri Lanka",
    "BGD": "Bangladesh", "MMR": "Myanmar", "KHM": "Cambodge", "SAU": "Arabie saoudite",
    "OMN": "Oman", "ARE": "Émirats arabes unis", "IRN": "Iran", "PAK": "Pakistan",
    "TON": "Tonga", "WSM": "Samoa", "KIR": "Kiribati", "MHL": "Îles Marshall",
    "FSM": "Micronésie", "PLW": "Palaos", "SLB": "Îles Salomon", "MAC": "Macao",
    "ABW": "Aruba", "UNKNOWN-CHN": "Chine (pavillon incertain)",
    "GRL": "Groenland", "FLK": "Îles Malouines", "NCL": "Nouvelle-Calédonie",
    "AGO": "Angola", "BHR": "Bahreïn", "QAT": "Qatar",
    "UNKNOWN-TWN": "Taïwan (pavillon incertain)",
    "UNKNOWN-BRA": "Brésil (pavillon incertain)",
    "UNKNOWN-NGA": "Nigeria (pavillon incertain)",
    "UNKNOWN": "Pavillon inconnu",
}

flag_csv = pd.read_csv(PROJECT_DIR / "exploration" / "results" / "04_activity_by_flag.csv")
known_flags = sorted(flag_csv["flag"].dropna().astype(str).unique())
ref_flags = pd.DataFrame({"flag": known_flags})
ref_flags["country_name_fr"] = ref_flags["flag"].map(COUNTRY).fillna("Non mappé")
ref_flags["is_mapped"] = ref_flags["flag"].isin(COUNTRY.keys())

# ---------------- Write (overwrite = rerunnable) ----------------
write_deltalake(REF_GEAR_URI, pa.Table.from_pandas(ref_gear, preserve_index=False),
                mode="overwrite", storage_options=SO)
write_deltalake(REF_FLAG_URI, pa.Table.from_pandas(ref_flags, preserve_index=False),
                mode="overwrite", storage_options=SO)

print("ref_geartype:", len(ref_gear), "rows")
print(ref_gear.groupby("gear_category").size().to_string())
n_map = int(ref_flags["is_mapped"].sum())
print(f"\nref_flags: {len(ref_flags)} rows, {n_map} mapped, "
      f"{len(ref_flags) - n_map} 'Non mappé'")

# Share of fishing hours covered by the mapping
fh = flag_csv.set_index("flag")["total_fishing_hours"]
covered = fh[fh.index.isin(COUNTRY.keys())].sum() / fh.sum()
print(f"Share of fishing hours covered by mapped flags: {covered:.2%}")

unmapped_top = (flag_csv[~flag_csv["flag"].isin(COUNTRY.keys())]
                .sort_values("total_fishing_hours", ascending=False)
                .head(10)[["flag", "total_fishing_hours"]])
print("\nTop unmapped flags (to complete if needed):")
print(unmapped_top.to_string(index=False))

# ---------------- Check against real Silver (Dec 2020 only) ----------------
silver = DeltaTable(SILVER_URI, storage_options=SO).to_pyarrow_dataset()
flags_seen, gears_seen = set(), set()
scanner = silver.scanner(
    columns=["flag", "geartype"],
    filter=(pds.field("year") == 2020) & (pds.field("month") == 12),
    batch_size=250_000)
for batch in scanner.to_batches():
    flags_seen.update(batch.column(0).unique().to_pylist())
    gears_seen.update(batch.column(1).unique().to_pylist())

bad_f = sorted(flags_seen - set(known_flags))
bad_g = sorted(gears_seen - set(known_gears))
print(f"\nSilver 2020-12: {len(flags_seen)} flags, {len(gears_seen)} gear types")
print("Flags missing from ref_flags   :", bad_f or "none")
print("Gears missing from ref_geartype:", bad_g or "none")
print("\nRESULT:", "PASS" if not bad_f and not bad_g else "CHECK")