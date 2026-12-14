# Models and where they come from

Every model in this service (fuzzy risk models, degree-day pests and rule-based models) records who made it, where its
values come from, its version and licence, and how far it has been checked. Each also has a `model_uuid` that names it
on every installation, so a result, a review or a complaint can be traced to one model and version. This file lists
the models the service ships with; `GET /api/v1/threat-model/` and `GET /api/v1/disease/` list those of an
installation, with the same fields.

## The fields

| Field | Required when adding | What it says |
|---|---|---|
| `author` | yes | Who made the model: company, institute or person. |
| `citation` | yes | Where its values come from: a paper (with DOI), a report or a web page. |
| `version` | no | The model's version, e.g. `3.0`. |
| `license` | no | The model's licence, e.g. `Apache-2.0`. |
| `validation_status` | no (default `unknown`) | How far it has been checked; see below. |
| `validation_note` | no | What was checked, where and when. |
| `model_uuid` | no | Give the one the model came with; otherwise a new one is made. It can't be changed later. |

Validation status, from least to most evidence:

| Status | Meaning |
|---|---|
| `unknown` | Nobody has said how the model was checked. |
| `literature` | Its values come from published sources, named in the citation; not checked in the field. |
| `expert_reviewed` | Reviewed by an agronomist or plant-protection expert. |
| `field_validated` | Compared with field observations; the note says where and when. |

Who may set which: anyone who may add or edit models can choose `unknown` or `literature`. `expert_reviewed` and
`field_validated` need a note (who reviewed the model, or where and when it was checked) and a platform admin of the
GateKeeper (403 otherwise); an Excel import goes no higher than `literature`. Whenever the status or its note is set or
changed, the service records who did it and when (`validation_set_by`, `validation_set_at`, from the signed-in account;
they can't be sent in a request). Without GateKeeper, the service's own accounts count as its operators.

Risk results name the model that gave them: the fuzzy risk answers carry `model_uuid` and `model_version` per row (in
JSON-LD, the model node is `urn:openagri:pdm:model:<model_uuid>`), and degree-day answers carry the pest's fields.

## Adding a model

`POST /api/v1/threat-model/` and `POST /api/v1/disease/` take the fields above next to the model's own; without
`author` and `citation` the answer is 422 and nothing is saved. The Excel imports (`/api/v1/threat-model/import-excel/`
and `/api/v1/pest-model/upload-excel/`) take them as form fields sent with the file, and give them to every model in it.

## The models' IDs

The models shipped with the service get `uuid5(ab8e2243-6d95-5903-a748-56706d079807, "<kind>:<names>")`, e.g.
`threat_model:Olive:Bactrocera oleae` for the olive fly, so they have the same `model_uuid` wherever they are installed
(the namespace is `uuid5(NAMESPACE_URL, "https://github.com/agstack/OpenAgri-PestAndDiseaseManagement/models")`).
Models added later get a random one, unless they bring their own. A new version of a model keeps its `model_uuid` and
changes `version`.

## Validation of the shipped models

**None of these models is field-validated.** Use their results as an indication of risk, together with field
monitoring, not as advice on their own. Agrobit's own statement (December 2026) is that its model rests on published
literature, monitoring data from one Italian region and regional forecasting models, and still needs an agronomic expert
review and at least one season of field checks.

## Fuzzy risk models shipped with the service (75)

- **Agrobit srl, iAgro PDM version 3.0** (71 models): the iAgro Pest & Disease Fuzzy Risk Model of
  [Agrobit srl](https://agrobit.ag/en/), made in the SmartCherry project (OpenAgri Open Call, SIP10). The package is in
  `app/iagro_pdm/` exactly as Agrobit published it (Apache-2.0; its README, developer guide and bibliography, with the
  source of every value, are there too), and its own engine calculates these models (`app/utils/iagro_pdm.py`); their
  rules are read-only in the service and change only when Agrobit publishes a new version. Validation: `literature`,
  not field-validated. 53 of them were version 2.0 here before 14 December 2026 (as adapted by VLF in May 2026); 18
  are new in 3.0. Agrobit removed the brown marmorated stink bug of hazelnut in 3.0 (no reliable weather-only model).
- **VLF** (4 models): potato and sugar beet, added by VLF on 28 September 2026 (commit 2ecb98c), calculated by the
  service's own fuzzy engine. VLF named sources for their values (`data/pest.json`, and the sheet "Scientific
  References" of `data/db_crops_PDM.xlsx`); several were wrong and are corrected (see "The literature check" below).
  Validation: late blight `literature`, the other three `unknown`; none is field-validated.

A new version of Agrobit's package replaces the folder as a whole, the list of file checksums in
`tests/test_iagro_pdm.py`, and the version in a new migration (as `d4e5f6a7b8c9` did for 3.0); the models keep their
`model_uuid`. The side-by-side comparison of 2.0 and 3.0 that preceded the change is in the OpenAgri change records.

| Crop | Threat | Common name | Made by | Version | Note | model_uuid |
|---|---|---|---|---|---|---|
| Almond | *Capnodis tenebrionis* | Flat-headed rootborer | Agrobit srl | 3.0 |  | `fcb0e297-bfae-5642-a3a0-383fc0b80286` |
| Almond | *Monilia spp* | Brown rot | Agrobit srl | 3.0 | new in 3.0 | `28829b50-d9b5-5d82-bfe9-cd1f4bfa0e95` |
| Almond | *Monosteira unicostata* | Almond false tiger | Agrobit srl | 3.0 |  | `bebf416c-a456-5e19-b49a-d960f16fe992` |
| Almond | *Myzus persicae* | Green peach aphid | Agrobit srl | 3.0 |  | `9e3f3399-3578-5850-8b6b-46d59f768fbc` |
| Almond | *Taphrina deformans* | Peach leaf curl | Agrobit srl | 3.0 | new in 3.0 | `8f5462b2-1ced-5988-b6e8-5c51c8d86063` |
| Apple | *Cydia pomonella* | Codling moth | Agrobit srl | 3.0 |  | `875b2713-8759-5b44-8f65-d180d6c7953e` |
| Apple | *Venturia inaequalis* | Apple scab | Agrobit srl | 3.0 |  | `b19d45ad-404f-5aff-ad94-858b65d52b87` |
| Apricot | *Anarsia lineatella* | Peach twig borer | Agrobit srl | 3.0 |  | `46e821d4-40fa-5c01-b451-556b85fd3c72` |
| Apricot | *Drosophila suzukii* | Spotted wing drosophila | Agrobit srl | 3.0 |  | `07d34cae-b017-52ed-ac5a-1ac795e3f625` |
| Apricot | *Monilia spp* | Brown rot | Agrobit srl | 3.0 |  | `cd21cdff-1422-5758-9182-952821e1ec32` |
| Avocado | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 3.0 |  | `0fd88989-97c4-5348-aa0b-121dceabdb46` |
| Avocado | *Oligonychus perseae* | Persea mite | Agrobit srl | 3.0 |  | `9ec26412-fd0a-503e-9a1c-1ee43d059c4d` |
| Avocado | *Pseudacysta perseae* | Avocado lace bug | Agrobit srl | 3.0 |  | `1f413439-d4b9-5a9e-bb28-860c514d0f9d` |
| Banana | *Pseudocercospora fijiensis* | Black sagatoka | Agrobit srl | 3.0 |  | `1cc14b98-57e8-54af-812b-184383b19617` |
| Cherry | *Drosophila suzukii* | Spotted wing drosophila | Agrobit srl | 3.0 |  | `68d46fd1-27fc-5435-9682-d3be59f1b51b` |
| Cherry | *Monilia spp* | Brown rot | Agrobit srl | 3.0 |  | `e551f691-a446-53ad-8e2f-ba84caee2a77` |
| Cherry | *Rhagoletis cerasi* | Cherry fruit fly | Agrobit srl | 3.0 |  | `cfcb56ff-3ff7-5bc2-b607-8d612728e3d6` |
| Citrus | *Aphis spiraecola* | Green citrus aphid | Agrobit srl | 3.0 |  | `a9d6f75d-6004-5e9d-86c6-4c429bcfd9ab` |
| Citrus | *Ceratitis capitata* | Mediterranean fruit fly | Agrobit srl | 3.0 |  | `298a718b-853a-59a0-a98f-89d3d7db6010` |
| Citrus | *Eutetranychus orientalis* | Oriental mite | Agrobit srl | 3.0 |  | `4ccb025f-6b3c-5795-b9c8-59160f8ef9ae` |
| Citrus | *Panonychus citri* | Citrus red mite | Agrobit srl | 3.0 |  | `b1ef73f2-bb21-5860-b3f7-2c3f49901bcc` |
| Cocoa | *Moniliophthora roreri* | Frosty pod rot | Agrobit srl | 3.0 |  | `13f243d2-ea69-5cb3-86b4-5982060b1e97` |
| Cocoa | *Phytophthora palmivora and P. megakarya* | Black pod disease | Agrobit srl | 3.0 |  | `0bea663b-9fe1-5283-a211-ffa07bcec6ac` |
| Coffee | *Colletotrichum kahawae* | Coffee berry disease | Agrobit srl | 3.0 |  | `6b8820f3-b6df-5ba4-a3e2-1729a4765adf` |
| Coffee | *Hemileia vastatrix* | Coffee leaf rust | Agrobit srl | 3.0 |  | `8fc61043-01db-554a-afcb-615ae2f54b4c` |
| Guava | *Bactrocera dorsalis and B. zonata* | Guava fruit fly | Agrobit srl | 3.0 |  | `637fa1b0-004f-5883-ac35-7c8c2da8fc40` |
| Guava | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 3.0 |  | `94d6d402-1909-5d29-8251-b1ef3b909cfc` |
| Hazelnut | *Monilia spp* | Brown rot | Agrobit srl | 3.0 |  | `385f0c09-d60d-55c5-8de9-2698c85a20a6` |
| Kiwi | *Botrytis cinerea* | Grey mold | Agrobit srl | 3.0 | new in 3.0 | `2fd2c4d8-a9d6-587d-8878-863d8021ddfd` |
| Kiwi | *Epiphyas postvittana* | Light brown apple moth | Agrobit srl | 3.0 | new in 3.0 | `c0f94b88-76f6-58d4-8010-2bc907715f94` |
| Kiwi | *Pseudaulacaspis pentagona* | White peach scale | Agrobit srl | 3.0 | new in 3.0 | `89f89723-e301-5bad-bee9-1b13219842d6` |
| Kiwi | *Pseudomonas syringae pv. actinidiae* | Bacterial canker | Agrobit srl | 3.0 | new in 3.0 | `e25032ca-18f4-5027-b057-862aeeb7c0bf` |
| Kiwi | *Sclerotinia sclerotiorum* | Sclerotinia rot | Agrobit srl | 3.0 | new in 3.0 | `f5591cde-0fce-5bbc-a441-4898e00cd708` |
| Mango | *Bactrocera dorsalis and B. zonata* | Guava fruit fly | Agrobit srl | 3.0 |  | `858b7c4a-3a0c-5bcd-860f-4fae634962bc` |
| Mango | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 3.0 |  | `81362e18-dced-5573-a212-05ede4fc7dd4` |
| Mango | *Oidium mangiferae* | Mango powdery mildew | Agrobit srl | 3.0 |  | `b9e3b337-e679-5c46-a53e-ed8e2f6682aa` |
| Olive | *Bactrocera oleae* | Olive fly | Agrobit srl | 3.0 |  | `c2c74403-aa17-5404-be6c-9d6c7bda8c61` |
| Olive | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 3.0 |  | `cafc2fc1-9159-5dac-b359-9e726a32c6cf` |
| Olive | *Prays oleae* | Olive moth | Agrobit srl | 3.0 |  | `8ed935cb-000f-5958-a848-040a2a1c1f84` |
| Olive | *Pseudocercospora cladosporioides* | Cercospora leaf spot | Agrobit srl | 3.0 |  | `7040d264-7e8f-52df-9093-627e0138adb3` |
| Olive | *Pseudomonas savastanoi* | Olive knot | Agrobit srl | 3.0 |  | `b65d7a1d-5729-5349-aa50-84bf0539a45d` |
| Olive | *Venturia oleaginea* | Olive leaf spot | Agrobit srl | 3.0 |  | `3d320562-0e94-5c83-9475-93b118d1def2` |
| Papaya | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 3.0 |  | `b9b65c2c-775e-5562-8df2-37e120c0515b` |
| Peach | *Ceratitis capitata* | Mediterranean fruit fly | Agrobit srl | 3.0 |  | `66efbaf1-340c-5761-b1d8-c467f2e81573` |
| Peach | *Drosophila suzukii* | Spotted wing drosophila | Agrobit srl | 3.0 |  | `c69ed7eb-4c35-50b3-88af-388b30601427` |
| Peach | *Monilia spp* | Brown rot | Agrobit srl | 3.0 |  | `7cac2280-78c1-57d7-b9f8-712a480551c8` |
| Peach | *Myzus persicae* | Green peach aphid | Agrobit srl | 3.0 |  | `2fd49072-6940-54ff-9c94-6961843abf18` |
| Peach | *Taphrina deformans* | Peach leaf curl | Agrobit srl | 3.0 |  | `2c53f76c-cbec-5c87-a9b5-4628e9284bbc` |
| Peach | *Taphrina deformans (fruits)* | Peach leaf curl (fruits) | Agrobit srl | 3.0 | new in 3.0 | `6a5dc8e4-9eaf-5733-980a-222d78f73cd6` |
| Pear | *Cydia pomonella* | Codling moth | Agrobit srl | 3.0 |  | `81869734-028b-569a-97d8-7de6946f3e8f` |
| Pear | *Erwinia amylovora* | Fire blight | Agrobit srl | 3.0 |  | `57629e6d-e651-5c74-bbf1-7504f18b36e6` |
| Pistachio | *Agonoscena pistaciae* | Pistachio psylla | Agrobit srl | 3.0 |  | `37d99b9a-1011-5702-8ae8-ea67e1780b96` |
| Pistachio | *Alternaria alternata* | Alternaria late blight | Agrobit srl | 3.0 |  | `6ebb0371-2d43-5b2f-8d7e-042ab0b18bd1` |
| Plum | *Anarsia lineatella* | Peach twig borer | Agrobit srl | 3.0 |  | `ae91b02b-43ec-5e4c-816b-cd03a4b3e5c8` |
| Plum | *Grapholita molesta* | Oriental fruit moth | Agrobit srl | 3.0 |  | `e25c51ce-4f7c-5963-9076-dbdcd22b1f18` |
| Plum | *Monilia spp* | Brown rot | Agrobit srl | 3.0 |  | `610aefe9-a23b-5f62-968a-a77c56d6bf05` |
| Pomegranate | *Alternaria alternata* | Heart rot and black spot | Agrobit srl | 3.0 | new in 3.0 | `64335f5c-2694-5ee9-b53c-6f41b6d12220` |
| Pomegranate | *Aphis punicae* | Pomegranate aphid | Agrobit srl | 3.0 | new in 3.0 | `fcd0c8f6-7eaf-5fa0-9c3c-0b305bf11ba5` |
| Pomegranate | *Bactrocera dorsalis and B. zonata* | Fruit flies | Agrobit srl | 3.0 | new in 3.0 | `7b15272b-354a-5662-9ee2-0b332c8eb9fe` |
| Pomegranate | *Botrytis cinerea* | Grey mold | Agrobit srl | 3.0 | new in 3.0 | `df2fb067-0e2d-53fc-8535-363a403ae02b` |
| Pomegranate | *Ceratitis capitata* | Mediterranean fruit fly | Agrobit srl | 3.0 | new in 3.0 | `8a6069ee-8e1f-5004-a53a-ac7202317b1a` |
| Pomegranate | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 3.0 | new in 3.0 | `d3ee90f5-8685-53f1-b71f-5ee7fc1cae15` |
| Pomegranate | *Coniella granati* | Crown and fruit rot | Agrobit srl | 3.0 | new in 3.0 | `efe0a504-aa39-5563-b668-b3eeac04f8d7` |
| Pomegranate | *Cryptoblabes gnidiella* | Honeydew moth | Agrobit srl | 3.0 | new in 3.0 | `ffd8df68-88d3-5542-90a0-f199a7541ef1` |
| Pomegranate | *Xanthomonas axonopodis pv. punicae* | Bacterial blight | Agrobit srl | 3.0 | new in 3.0 | `55f60fe0-6822-56ef-b248-ad9504be377e` |
| Potato | *Leptinotarsa decemlineata* |  | VLF | – | partly sourced | `816a97af-1e82-5447-81a0-e85398606bd4` |
| Potato | *Phytophthora infestans* |  | VLF | – | sources agree | `2a17a1ef-f7c5-54f8-a385-866ae899fbaf` |
| Sugar Beets | *Cercospora beticola* |  | VLF | – | disagrees with the literature | `70d0ebd7-1cd8-5b8f-a437-ad0dece61ce7` |
| Sugar Beets | *Erysiphe betae* |  | VLF | – | no source found | `fd5ed85a-0bc2-537b-91ea-3fe2b4e03b50` |
| Vineyard | *Botrytis cinerea* | Grey mold | Agrobit srl | 3.0 |  | `f6eb0204-5516-5f5a-aea2-6456a819f280` |
| Vineyard | *Cryptoblabes gnidiella* | Honeydew moth | Agrobit srl | 3.0 | new in 3.0 | `0a7fc8dd-ca0c-556c-9b48-2d673a2eded5` |
| Vineyard | *Guignardia bidwelli* | Black rot | Agrobit srl | 3.0 |  | `b528c774-476a-5d24-abc5-dd7f0b5d8c5a` |
| Vineyard | *Phomopsis viticola* | Phomopsis cane and leaf spot | Agrobit srl | 3.0 |  | `bba60834-7a4d-5c44-a1f4-f3783513c9b0` |
| Vineyard | *Plasmopora viticola* | Downy mildew | Agrobit srl | 3.0 |  | `e7503f5f-e687-5078-b849-5b65ee2f4ab0` |
| Vineyard | *Uncinula necator* | Powdery mildew | Agrobit srl | 3.0 |  | `2b2b6a03-a359-5d5a-8a2b-40afa12596bb` |

## Example degree-day pests (OpenAgri Installer examples)

The OpenAgri Installer's example data (`python3 openagri.py examples`) adds five degree-day pests, made by "OpenAgri
example data" with their stages from published sources (checked 14 December 2026; validation `literature`). They are
examples for demonstration, not reviewed by an entomologist and not checked in the field. Each pest's citation names
its sources and its validation note says what matches and what is rounded.

| Pest | Base | Stages from | Source |
|---|---|---|---|
| Olive fruit fly (DACUOL) | 9 °C | first eggs in the summer fruit: about 380 degree-days per generation | Petacchi et al. 2015, doi:10.1111/jen.12189; base 8.99 °C in Caselli & Petacchi 2021, doi:10.3390/insects12090802 |
| European grapevine moth (POLYBO) | 10 °C | 1 January: the Touzeau model's sums (125, 200, 370, 500, 565, 820, 950) | Balduque-Gil et al. 2023, doi:10.3390/plants12030633 (Table S3); Pavan et al. 2006, Bulletin of Insectology 59: 105-109 |
| Tomato leaf miner (GNORAB) | 8 °C | egg 104, larva 239, pupa 117 degree-days per generation | Barrientos et al. 1998, doi:10.7764/rcia.v25i3.659 |
| Codling moth (CARPPO) | 10 °C | 1 January: 110, 250, 650, 1200 | Juszczak et al. 2012, doi:10.1007/s00484-012-0531-0 (Table 1, after Brunner and Hoyt) |
| Colorado potato beetle (LPTNDE) | 10 °C | 1 January: emergence 60-90, egg laying from about 150, summer adults from 420 | EFSA 2020, doi:10.2903/j.efsa.2020.6359; Walgenbach & Wyman 1984, doi:10.1093/aesa/77.5.604 |

Before 14 December 2026 they had typical values; the grapevine moth's stages came two to four weeks late. Migration
`f6a7b8c9d0e1` moves installations whose example pests are unchanged to these values.

## The literature check (14 December 2026)

Every reference was looked up in Crossref and its values read in the paper. VLF's four models:

| Model | VLF cited | Found |
|---|---|---|
| Late blight | Fry et al. 1983, Phytopathology 73:1109-1114; EPPO datasheet PHYTIN | Those pages are another paper (Fry et al. 1983 is 73:1054, without thresholds); EPPO has no such datasheet. The values agree with Mizubuti & Fry 1998 (doi:10.1094/PHYTO.1998.88.8.837), Maziero et al. 2009 (doi:10.1094/PDIS-93-5-0459) and the Irish Rules (Cucak et al. 2019, doi:10.3390/agronomy9090515): `literature`. |
| Colorado potato beetle | Logan et al. 1985, Environ. Entomol. 14:255-260; EPPO LPTNDE | Logan is 14:275-283 (doi:10.1093/ee/14.3.275). Base 10 °C and optimum 25-30 °C agree; no source for the 38 °C limit or the humidity bands: `unknown`. |
| Cercospora leaf spot | Shane & Teng 1984, Phytopathology 74:1150-1155; Windels et al. 1998 | Shane & Teng 1984 is a report (1983 Sugarbeet Research and Extension Reports 14: 174-179); Windels et al. is right (doi:10.1094/PDIS.1998.82.7.716). Wolf & Verreet 2005 (doi:10.1094/PHYTO-95-0269) found the optimum at 20-25 °C and infection only above 95 % humidity or on wet leaves; the model has 25-30 °C and "High" at 50-90 %: `unknown`, needs an expert's review. |
| Powdery mildew | Asher & Williams 1991, Plant Pathology 40:408-416 | It is 40:100-107 (doi:10.1111/j.1365-3059.1991.tb02298.x) and forecasts the national incidence from February and March frosts; no source for 20-26 °C: `unknown`. |

The model rules are unchanged; their citations and notes in the database are corrected by migration `f6a7b8c9d0e1`.

Until 14 December 2026 the service's engine scored the Cercospora leaf spot model like an insect, from each day's own
weather, because its genus was missing from the engine's list of fungi (`app/utils/fuzzy_risk.py`); since then it uses
the 7-day averages, as the other fungi do. On the weather of 2025 and 2026 at the example farms in West Flanders and
Thessaly, 7 days moved from Moderate to Low; the model reached High on no day, before or after.
