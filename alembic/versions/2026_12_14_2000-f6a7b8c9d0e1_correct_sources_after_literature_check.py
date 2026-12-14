"""correct the sources of VLF's potato and sugar beet models and of the example pests, after a literature check

On 14 December 2026 every reference was looked up and its values read in the paper (MODELS.md; OpenAgri change
records). Two kinds of rows change:

- VLF's four fuzzy risk models (commit 2ecb98c) did name sources, in data/pest.json and data/db_crops_PDM.xlsx, but
  several were wrong (wrong pages, another paper, a datasheet that doesn't exist). They get the corrected references
  and a note on what the check found: late blight agrees with the literature ("literature"); the Colorado potato
  beetle, Cercospora leaf spot and powdery mildew models stay "unknown".
- The five degree-day pests of the OpenAgri Installer's example data (author "OpenAgri example data"): stages moved to
  the published values (European grapevine moth, codling moth, Colorado potato beetle, olive fruit fly), every pest's
  sources named, "literature".

Only rows still exactly as they were shipped or sent are changed (for the example pests: description, citation,
status, note and every stage), so a model someone edited stays as it is. Undo restores the old values on the rows
still exactly as this migration left them. Who set the validation is recorded as "OpenAgri literature check".

Revision ID: f6a7b8c9d0e1
Revises: e5f6a7b8c9d0
Create Date: 2026-12-14 20:00:00.000000

"""
import datetime
import uuid
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "f6a7b8c9d0e1"
down_revision: Union[str, None] = "e5f6a7b8c9d0"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_SET_BY = "OpenAgri literature check"

# The same namespace and naming as models.provenance.stable_model_uuid (kept here so the migration never changes).
_NAMESPACE = uuid.UUID("ab8e2243-6d95-5903-a748-56706d079807")


def _stable_uuid(kind: str, *parts: str) -> uuid.UUID:
    return uuid.uuid5(_NAMESPACE, ":".join([kind, *(p.strip() for p in parts)]))


# VLF's models, as migration c3d4e5f6a7b8 left them.
_VLF_AUTHOR = "VLF (OpenAgri project)"
_VLF_BEFORE = {
    "citation": ("Added to the OpenAgri Pest and Disease service by VLF on 28 September 2026 "
                 "(agstack/OpenAgri-PestAndDiseaseManagement, commit 2ecb98c); the sources of its values "
                 "aren't recorded."),
    "validation_status": "unknown",
    "validation_note": "Not field-validated.",
}
_VLF_GAVE = "Values given by VLF (commit 2ecb98c, 28 September 2026)"
_VLF_AFTER = {
    ("Potato", "Phytophthora infestans"): {
        "citation": (f"{_VLF_GAVE}; checked against Mizubuti E. S. G., Fry W. E. (1998), Phytopathology 88: "
                     "837-843, https://doi.org/10.1094/PHYTO.1998.88.8.837; Maziero J. M. N., Maffia L. A., Mizubuti "
                     "E. S. G. (2009), Plant Disease 93: 459-466, https://doi.org/10.1094/PDIS-93-5-0459; Cucak M. et "
                     "al. (2019), Agronomy 9: 515, https://doi.org/10.3390/agronomy9090515."),
        "validation_status": "literature",
        "validation_note": ("Checked 14 December 2026: the optimum of 15-23 °C, relative humidity above 90 % and 10 "
                            "wet hours agree with these papers. VLF's own references don't hold: Phytopathology "
                            "73:1109-1114 is another paper (Fry et al. 1983 is 73:1054, without thresholds) and EPPO "
                            "has no datasheet for this pathogen. Not field-validated."),
    },
    ("Potato", "Leptinotarsa decemlineata"): {
        "citation": (f"{_VLF_GAVE}, citing Logan P. A., Casagrande R. A., Faubert H. H., Drummond F. A. (1985), "
                     "Environmental Entomology 14: 275-283, https://doi.org/10.1093/ee/14.3.275, and the EPPO "
                     "datasheet on Leptinotarsa decemlineata, https://gd.eppo.int/taxon/LPTNDE/datasheet."),
        "validation_status": "unknown",
        "validation_note": ("Checked 14 December 2026: the base of 10 °C and the optimum of 25-30 °C agree with these "
                            "sources (VLF gave Logan's pages as 255-260). No source was found for the upper limit of "
                            "38 °C or for the humidity bands. Not field-validated."),
    },
    ("Sugar Beets", "Cercospora beticola"): {
        "citation": (f"{_VLF_GAVE}, citing Shane W. W., Teng P. S. (1984), Cercospora beticola infection prediction "
                     "model, 1983 Sugarbeet Research and Extension Reports 14: 174-179, and Windels C. E. et al. "
                     "(1998), Plant Disease 82: 716-726, https://doi.org/10.1094/PDIS.1998.82.7.716."),
        "validation_status": "unknown",
        "validation_note": ("Checked 14 December 2026: VLF gave Shane and Teng as Phytopathology 74:1150-1155, which "
                            "doesn't exist. Wolf and Verreet (2005), Phytopathology 95: 269-274, "
                            "https://doi.org/10.1094/PHYTO-95-0269, found the optimum at 20-25 °C and infection only "
                            "above 95 % humidity or on wet leaves; this model's optimum is 25-30 °C and it rates "
                            "50-90 % as high risk. Needs an expert's review. Not field-validated."),
    },
    ("Sugar Beets", "Erysiphe betae"): {
        "citation": (f"{_VLF_GAVE}, citing Asher M. J. C., Williams G. E. (1991), Forecasting the national incidence "
                     "of sugar-beet powdery mildew from weather data in Britain, Plant Pathology 40: 100-107, "
                     "https://doi.org/10.1111/j.1365-3059.1991.tb02298.x."),
        "validation_status": "unknown",
        "validation_note": ("Checked 14 December 2026: VLF gave the pages as 408-416. The paper forecasts the "
                            "national incidence from ground frosts in February and March and gives no temperature "
                            "range for infection; no source was found for this model's 20-26 °C. Not "
                            "field-validated."),
    },
}

# The Installer's example pests: as its examples sent them until now (and as test-deploy gave FMIS's), and after.
_EXAMPLE_AUTHOR = "OpenAgri example data"

_EXAMPLES_BEFORE = {
    ("DACUOL", "Olive fruit fly"): {
        "description": ("Bactrocera oleae. Degree-days above 9 °C counted from the first catch of the summer "
                        "generation, about 380 degree-days per generation (typical values from the literature)."),
        "citation": ("Typical values from the literature, picked to show how the OpenAgri Pest and Disease service "
                     "works (OpenAgri Installer example data); not a reviewed model."),
        "validation_status": "unknown",
        "validation_note": "An example for demonstration, not for advice.",
        "stages": [
            (0, 100, "Eggs laid in receptive fruit"),
            (100, 250, "Larvae feeding inside the fruit"),
            (250, 380, "Pupae; next generation emerges at about 380"),
            (380, 760, "Second generation, egg to adult"),
            (760, 1140, "Third generation, egg to adult"),
        ],
    },
    ("POLYBO", "European grapevine moth"): {
        "description": ("Lobesia botrana. Degree-days above 10 °C counted from 1 January (typical values from the "
                        "literature)."),
        "citation": ("Typical values from the literature, picked to show how the OpenAgri Pest and Disease service "
                     "works (OpenAgri Installer example data); not a reviewed model."),
        "validation_status": "unknown",
        "validation_note": "An example for demonstration, not for advice.",
        "stages": [
            (0, 150, "Overwintering pupae"),
            (150, 400, "First flight (flower-cluster generation)"),
            (400, 800, "First-generation larvae in the flower clusters"),
            (800, 1150, "Second flight and egg laying on berries: main treatment window"),
            (1150, 1550, "Second-generation larvae in the bunches"),
            (1550, 2000, "Third flight and larvae in warm seasons"),
        ],
    },
    ("GNORAB", "Tomato leaf miner"): {
        "description": ("Tuta absoluta. Degree-days above 8 °C per generation: egg about 104, larva about 239, pupa "
                        "about 117 (Barrientos et al. 1998)."),
        "citation": ("Degree-days per stage from Barrientos et al. (1998); OpenAgri Installer example data, not a "
                     "reviewed model."),
        "validation_status": "unknown",
        "validation_note": "An example for demonstration, not for advice.",
        "stages": [
            (0, 104, "Eggs"),
            (104, 343, "Larvae mining leaves and fruit"),
            (343, 460, "Pupae; next generation emerges at about 460"),
            (460, 920, "Second generation"),
            (920, 1380, "Third generation"),
        ],
    },
    ("CARPPO", "Codling moth"): {
        "description": ("Cydia pomonella. Degree-days above 10 °C counted from 1 January (typical values from the "
                        "literature)."),
        "citation": ("Typical values from the literature, picked to show how the OpenAgri Pest and Disease service "
                     "works (OpenAgri Installer example data); not a reviewed model."),
        "validation_status": "unknown",
        "validation_note": "An example for demonstration, not for advice.",
        "stages": [
            (0, 110, "Overwintering larvae pupate"),
            (110, 250, "First moth flight (set the biofix)"),
            (250, 450, "First-generation egg hatch: main larvicide window"),
            (450, 700, "First-generation larvae in the fruit"),
            (700, 1000, "Second flight and second-generation egg hatch"),
            (1000, 1400, "Second-generation larvae"),
        ],
    },
    ("LPTNDE", "Colorado potato beetle"): {
        "description": ("Leptinotarsa decemlineata. Degree-days above 10 °C counted from 1 January (typical values "
                        "from the literature)."),
        "citation": ("Typical values from the literature, picked to show how the OpenAgri Pest and Disease service "
                     "works (OpenAgri Installer example data); not a reviewed model."),
        "validation_status": "unknown",
        "validation_note": "An example for demonstration, not for advice.",
        "stages": [
            (0, 185, "Overwintered adults emerge and colonise the field"),
            (185, 260, "Egg laying and first egg hatch"),
            (260, 420, "Larvae: main damage and treatment window"),
            (420, 600, "Pupation in the soil; summer adults emerge"),
        ],
    },
}

_EXAMPLES_AFTER = {
    ("DACUOL", "Olive fruit fly"): {
        "description": ("Bactrocera oleae. Degree-days above 9 °C counted from the first eggs laid in the summer "
                        "fruit (the first catch of the summer generation in traps comes a little earlier); about 380"
                        " degree-days from egg to adult (Petacchi et al. 2015)."),
        "citation": ("Petacchi R., Marchi S., Federici S., Ragaglini G. (2015). Large-scale simulation of "
                     "temperature-dependent phenology in wintering populations of Bactrocera oleae (Rossi). Journal "
                     "of Applied Entomology 139: 496-509. https://doi.org/10.1111/jen.12189; base temperature 8.99 "
                     "°C as given by Caselli A., Petacchi R. (2021). Insects 12: 802. "
                     "https://doi.org/10.3390/insects12090802"),
        "validation_status": "literature",
        "validation_note": ("Checked 14 December 2026: 379 degree-days above 8.99 °C from egg laying to adult. The "
                            "later generations repeat the cycle and leave out the days before the females lay. An "
                            "example for demonstration, not for advice."),
        "stages": [
            (0, 380, "First generation in the fruit: eggs, larvae, then pupae; adults emerge at about 380"),
            (380, 760, "Second generation, egg to adult"),
            (760, 1140, "Third generation, egg to adult"),
        ],
    },
    ("POLYBO", "European grapevine moth"): {
        "description": ("Lobesia botrana. Degree-days above 10 °C counted from 1 January (the Touzeau model, as "
                        "given by Balduque-Gil et al. 2023)."),
        "citation": ("Balduque-Gil J., Lacueva-Pérez F. J., Labata-Lezaun G., del-Hoyo-Alonso R., Ilarri S., et al. "
                     "(2023). Big Data and Machine Learning to Improve European Grapevine Moth (Lobesia botrana) "
                     "Predictions. Plants 12: 633. https://doi.org/10.3390/plants12030633 (Touzeau model, Table S3);"
                     " Pavan F., Zandigiacomo P., Dalla Montà L. (2006). Influence of the grape-growing area on the "
                     "phenology of Lobesia botrana second generation. Bulletin of Insectology 59(2): 105-109."),
        "validation_status": "literature",
        "validation_note": ("Checked 14 December 2026: the stage limits are the Touzeau model's sums (125, 200, 370,"
                            " 500, 565, 820, 950); its authors find it not accurate enough in Aragón. In north-east "
                            "Italy half of the second-flight catches came at 500-694 and of the third at 1031-1400 "
                            "degree-days (Pavan et al.). An example for demonstration, not for advice."),
        "stages": [
            (0, 125, "Overwintering pupae; the first moths fly before the flight peak at about 125"),
            (125, 200, "First flight and egg laying on the flower clusters"),
            (200, 370, "First-generation larvae in the flower clusters"),
            (370, 500, "First-generation pupae"),
            (500, 565, "Second flight and egg laying on the berries"),
            (565, 820, "Second-generation larvae in the bunches"),
            (820, 950, "Second-generation pupae"),
            (950, 1400, "Third flight (from about 950) and third-generation larvae, in warm seasons"),
        ],
    },
    ("GNORAB", "Tomato leaf miner"): {
        "description": ("Tuta absoluta. Degree-days above 8 °C per generation: egg about 104, larva about 239, pupa "
                        "about 117 (Barrientos et al. 1998)."),
        "citation": ("Barrientos R., Apablaza J., Norero A., Estay P. (1998). Threshold temperature and thermal "
                     "constant for development of the South American tomato moth, Tuta absoluta (Lepidoptera: "
                     "Gelechiidae). Ciencia e Investigación Agraria 25(3): 133-137. "
                     "https://doi.org/10.7764/rcia.v25i3.659"),
        "validation_status": "literature",
        "validation_note": ("Checked 14 December 2026: egg 103.8, larva 238.5 and pupa 117.3 degree-days; lower "
                            "threshold 8.14 °C from egg to adult (laboratory, Chile). The second and third "
                            "generations repeat the cycle and leave out the days before the adults lay. An example "
                            "for demonstration, not for advice."),
        "stages": [
            (0, 104, "Eggs"),
            (104, 343, "Larvae mining leaves and fruit"),
            (343, 460, "Pupae; next generation emerges at about 460"),
            (460, 920, "Second generation"),
            (920, 1380, "Third generation"),
        ],
    },
    ("CARPPO", "Codling moth"): {
        "description": ("Cydia pomonella. Degree-days above 10 °C counted from 1 January (Juszczak et al. 2012, "
                        "after Brunner and Hoyt)."),
        "citation": ("Juszczak R., Kuchar L., Leśny J., Olejnik J. (2012). Climate change impact on development "
                     "rates of the codling moth (Cydia pomonella L.) in the Wielkopolska region, Poland. "
                     "International Journal of Biometeorology 57: 31-44. https://doi.org/10.1007/s00484-012-0531-0 "
                     "(Table 1, after Brunner and Hoyt)."),
        "validation_status": "literature",
        "validation_note": ("Checked 14 December 2026: 110, 250, 650 and 1200 degree-days above 10 °C from 1 January"
                            " as in the source's Table 1. The source counts with a sine method and a 31.1 °C "
                            "cut-off; this service averages the day's maximum and minimum, which gives fewer "
                            "degree-days on cool spring days, so the stages come a little later. The end at 1400 "
                            "only closes the last stage. An example for demonstration, not for advice."),
        "stages": [
            (0, 110, "Overwintering generation; no moths caught yet"),
            (110, 250, "First moth flight: first moths in pheromone traps at about 110"),
            (250, 650, "First-generation larvae hatch (from about 250) and enter the fruit"),
            (650, 1200, "Second flight and second-generation egg hatch"),
            (1200, 1400, "Second-generation larvae in the fruit; nearly all hatched by about 1200"),
        ],
    },
    ("LPTNDE", "Colorado potato beetle"): {
        "description": ("Leptinotarsa decemlineata. Degree-days above 10 °C counted from 1 January (EFSA 2020; "
                        "Walgenbach and Wyman 1984)."),
        "citation": ("EFSA Panel on Plant Health (2020). Pest categorisation of Leptinotarsa decemlineata. EFSA "
                     "Journal 18(12): 6359. https://doi.org/10.2903/j.efsa.2020.6359; Walgenbach J. F., Wyman J. A. "
                     "(1984). Colorado potato beetle (Coleoptera: Chrysomelidae) development in relation to "
                     "temperature in Wisconsin. Annals of the Entomological Society of America 77: 604-609. "
                     "https://doi.org/10.1093/aesa/77.5.604"),
        "validation_status": "literature",
        "validation_note": ("Checked 14 December 2026: adults emerge at 60-90 degree-days, then 51-70 for feeding, "
                            "mating and egg laying, and about 300 from egg to adult (EFSA); egg 67, larva 224, pupa "
                            "86 degree-days above 11 °C (Walgenbach and Wyman). The stage limits are rounded from "
                            "these. An example for demonstration, not for advice."),
        "stages": [
            (0, 150, "Overwintered adults emerge (from about 60-90) and feed"),
            (150, 260, "Egg laying and first egg hatch"),
            (260, 420, "Larvae: main feeding damage"),
            (420, 600, "Pupation in the soil; summer adults emerge"),
        ],
    },
}


def _set_by(undo: bool) -> dict:
    """Who set the validation and when: this check, now; on undo nobody, as before."""
    if undo:
        return {"set_by": None, "set_at": None}
    return {"set_by": _SET_BY, "set_at": datetime.datetime.now(datetime.timezone.utc)}


def _swap_vlf(conn, undo: bool) -> None:
    """Every VLF model still exactly as before this migration gets its new values (on undo: the other way round)."""
    for (crop, name), fields in _VLF_AFTER.items():
        old, new = (fields, _VLF_BEFORE) if undo else (_VLF_BEFORE, fields)
        conn.execute(
            sa.text("UPDATE threat_model SET citation = :citation, validation_status = :status, "
                    "validation_note = :note, validation_set_by = :set_by, validation_set_at = :set_at "
                    "WHERE model_uuid = :uid AND author = :author AND citation = :old_citation "
                    "AND validation_status = :old_status AND validation_note IS NOT DISTINCT FROM :old_note"),
            {"citation": new["citation"], "status": new["validation_status"], "note": new["validation_note"],
             **_set_by(undo), "uid": _stable_uuid("threat_model", crop, name), "author": _VLF_AUTHOR,
             "old_citation": old["citation"], "old_status": old["validation_status"],
             "old_note": old["validation_note"]},
        )


def _swap_examples(conn, undo: bool) -> None:
    """Every example pest still exactly as before this migration (fields and stages) gets its new fields and stages
    (on undo: the other way round)."""
    before, after = (_EXAMPLES_AFTER, _EXAMPLES_BEFORE) if undo else (_EXAMPLES_BEFORE, _EXAMPLES_AFTER)
    rows = conn.execute(
        sa.text("SELECT id, eppo_code, name, description, citation, validation_status, validation_note "
                "FROM disease WHERE author = :author"),
        {"author": _EXAMPLE_AUTHOR},
    ).fetchall()
    for row_id, code, name, description, citation, status, note in rows:
        old, new = before.get((code, name)), after.get((code, name))
        if old is None or (description, citation, status, note) != (
                old["description"], old["citation"], old["validation_status"], old["validation_note"]):
            continue
        stages = conn.execute(
            sa.text('SELECT start, "end", descriptor FROM gddinterval WHERE disease_id = :id ORDER BY start, "end"'),
            {"id": row_id},
        ).fetchall()
        if [tuple(s) for s in stages] != list(old["stages"]):
            continue
        conn.execute(
            sa.text("UPDATE disease SET description = :description, citation = :citation, "
                    "validation_status = :status, validation_note = :note, validation_set_by = :set_by, "
                    "validation_set_at = :set_at WHERE id = :id"),
            {"description": new["description"], "citation": new["citation"], "status": new["validation_status"],
             "note": new["validation_note"], **_set_by(undo), "id": row_id},
        )
        conn.execute(sa.text("DELETE FROM gddinterval WHERE disease_id = :id"), {"id": row_id})
        for start, end, descriptor in new["stages"]:
            conn.execute(
                sa.text('INSERT INTO gddinterval (start, "end", descriptor, disease_id) '
                        "VALUES (:start, :end, :descriptor, :id)"),
                {"start": start, "end": end, "descriptor": descriptor, "id": row_id},
            )


def upgrade() -> None:
    conn = op.get_bind()
    _swap_vlf(conn, undo=False)
    _swap_examples(conn, undo=False)


def downgrade() -> None:
    conn = op.get_bind()
    _swap_vlf(conn, undo=True)
    _swap_examples(conn, undo=True)
