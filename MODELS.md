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
monitoring, not as advice on their own. Agrobit's own statement (December 2026) is that its model still needs an
agronomic expert review and at least one season of field checks.

## Fuzzy risk models shipped with the service (58)

- **Agrobit srl, version 2.0** (54 models): the iAgro Pest & Disease Fuzzy Risk Model of
  [Agrobit srl](https://agrobit.ag/en/), made in the SmartCherry project (OpenAgri Open Call, SIP10) and adapted for this
  service by VLF in May 2026. The sources of the 2.0 values aren't recorded here; Agrobit's version 3.0 (December 2026)
  gives a source for every value and is to replace these models. Validation: `unknown`, not field-validated.
- **VLF** (4 models): potato and sugar beet, added by VLF on 28 September 2026 (commit 2ecb98c). The sources of their
  values aren't recorded. Validation: `unknown`, not field-validated.

| Crop | Threat | Common name | Made by | Version | model_uuid |
|---|---|---|---|---|---|
| Almond | *Capnodis tenebrionis* | Flat-headed rootborer | Agrobit srl | 2.0 | `fcb0e297-bfae-5642-a3a0-383fc0b80286` |
| Almond | *Monosteira unicostata* | Almond false tiger | Agrobit srl | 2.0 | `bebf416c-a456-5e19-b49a-d960f16fe992` |
| Almond | *Myzus persicae* | Green peach aphid | Agrobit srl | 2.0 | `9e3f3399-3578-5850-8b6b-46d59f768fbc` |
| Apple | *Cydia pomonella* | Codling moth | Agrobit srl | 2.0 | `875b2713-8759-5b44-8f65-d180d6c7953e` |
| Apple | *Venturia inaequalis* | Apple scab | Agrobit srl | 2.0 | `b19d45ad-404f-5aff-ad94-858b65d52b87` |
| Apricot | *Anarsia lineatella* | Peach twig borer | Agrobit srl | 2.0 | `46e821d4-40fa-5c01-b451-556b85fd3c72` |
| Apricot | *Drosophila suzukii* | Spotted wing drosophila | Agrobit srl | 2.0 | `07d34cae-b017-52ed-ac5a-1ac795e3f625` |
| Apricot | *Monilia spp* | Brown rot | Agrobit srl | 2.0 | `cd21cdff-1422-5758-9182-952821e1ec32` |
| Avocado | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 2.0 | `0fd88989-97c4-5348-aa0b-121dceabdb46` |
| Avocado | *Oligonychus perseae* | Persea mite | Agrobit srl | 2.0 | `9ec26412-fd0a-503e-9a1c-1ee43d059c4d` |
| Avocado | *Pseudacysta perseae* | Avocado lace bug | Agrobit srl | 2.0 | `1f413439-d4b9-5a9e-bb28-860c514d0f9d` |
| Banana | *Pseudocercospora fijiensis* | Black sagatoka | Agrobit srl | 2.0 | `1cc14b98-57e8-54af-812b-184383b19617` |
| Cherry | *Drosophila suzukii* | Spotted wing drosophila | Agrobit srl | 2.0 | `68d46fd1-27fc-5435-9682-d3be59f1b51b` |
| Cherry | *Monilia spp* | Brown rot | Agrobit srl | 2.0 | `e551f691-a446-53ad-8e2f-ba84caee2a77` |
| Cherry | *Rhagoletis cerasi* | Cherry fruit fly | Agrobit srl | 2.0 | `cfcb56ff-3ff7-5bc2-b607-8d612728e3d6` |
| Citrus | *Aphis spiraecola* | Green citrus aphid | Agrobit srl | 2.0 | `a9d6f75d-6004-5e9d-86c6-4c429bcfd9ab` |
| Citrus | *Ceratitis capitata* | Mediterranean fruit fly | Agrobit srl | 2.0 | `298a718b-853a-59a0-a98f-89d3d7db6010` |
| Citrus | *Eutetranychus orientalis* | Oriental mite | Agrobit srl | 2.0 | `4ccb025f-6b3c-5795-b9c8-59160f8ef9ae` |
| Citrus | *Panonychus citri* | Citrus red mite | Agrobit srl | 2.0 | `b1ef73f2-bb21-5860-b3f7-2c3f49901bcc` |
| Cocoa | *Moniliophthora roreri* | Frosty pod rot | Agrobit srl | 2.0 | `13f243d2-ea69-5cb3-86b4-5982060b1e97` |
| Cocoa | *Phytophthora palmivora and P. megakarya* | Black pod disease | Agrobit srl | 2.0 | `0bea663b-9fe1-5283-a211-ffa07bcec6ac` |
| Coffee | *Colletotrichum kahawae* | Coffee berry disease | Agrobit srl | 2.0 | `6b8820f3-b6df-5ba4-a3e2-1729a4765adf` |
| Coffee | *Hemileia vastatrix* | Coffee leaf rust | Agrobit srl | 2.0 | `8fc61043-01db-554a-afcb-615ae2f54b4c` |
| Guava | *Bactrocera dorsalis and B. zonata* | Guava fruit fly | Agrobit srl | 2.0 | `637fa1b0-004f-5883-ac35-7c8c2da8fc40` |
| Guava | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 2.0 | `94d6d402-1909-5d29-8251-b1ef3b909cfc` |
| Hazelnut | *Halyomorpha halys* | Brown marmorated stink bug | Agrobit srl | 2.0 | `e7401dd7-691f-5a98-80cd-8ce81d2d516c` |
| Hazelnut | *Monilia spp* | Brown rot | Agrobit srl | 2.0 | `385f0c09-d60d-55c5-8de9-2698c85a20a6` |
| Mango | *Bactrocera dorsalis and B. zonata* | Fruit fly | Agrobit srl | 2.0 | `858b7c4a-3a0c-5bcd-860f-4fae634962bc` |
| Mango | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 2.0 | `81362e18-dced-5573-a212-05ede4fc7dd4` |
| Mango | *Oidium mangiferae* | Mango powdery mildew | Agrobit srl | 2.0 | `b9e3b337-e679-5c46-a53e-ed8e2f6682aa` |
| Olive | *Bactrocera oleae* | Olive fly | Agrobit srl | 2.0 | `c2c74403-aa17-5404-be6c-9d6c7bda8c61` |
| Olive | *Colletotrichum gloeosporioides* | Olive anthracnose | Agrobit srl | 2.0 | `cafc2fc1-9159-5dac-b359-9e726a32c6cf` |
| Olive | *Prays oleae* | Olive moth | Agrobit srl | 2.0 | `8ed935cb-000f-5958-a848-040a2a1c1f84` |
| Olive | *Pseudocercospora cladosporioides* | Cercospora leaf spot | Agrobit srl | 2.0 | `7040d264-7e8f-52df-9093-627e0138adb3` |
| Olive | *Pseudomonas savastanoi* | Olive knot | Agrobit srl | 2.0 | `b65d7a1d-5729-5349-aa50-84bf0539a45d` |
| Olive | *Venturia oleaginea* | Olive leaf spot | Agrobit srl | 2.0 | `3d320562-0e94-5c83-9475-93b118d1def2` |
| Papaya | *Colletotrichum gloeosporioides* | Anthracnose | Agrobit srl | 2.0 | `b9b65c2c-775e-5562-8df2-37e120c0515b` |
| Peach | *Ceratitis capitata* | Mediterranean fruit fly | Agrobit srl | 2.0 | `66efbaf1-340c-5761-b1d8-c467f2e81573` |
| Peach | *Drosophila suzukii* | Spotted wing drosophila | Agrobit srl | 2.0 | `c69ed7eb-4c35-50b3-88af-388b30601427` |
| Peach | *Monilia spp* | Brown rot | Agrobit srl | 2.0 | `7cac2280-78c1-57d7-b9f8-712a480551c8` |
| Peach | *Myzus persicae* | Green peach aphid | Agrobit srl | 2.0 | `2fd49072-6940-54ff-9c94-6961843abf18` |
| Peach | *Taphrina deformans* | Peach leaf curl (fruits) | Agrobit srl | 2.0 | `2c53f76c-cbec-5c87-a9b5-4628e9284bbc` |
| Pear | *Cydia pomonella* | Codling moth | Agrobit srl | 2.0 | `81869734-028b-569a-97d8-7de6946f3e8f` |
| Pear | *Erwinia amylovora* | Fire blight | Agrobit srl | 2.0 | `57629e6d-e651-5c74-bbf1-7504f18b36e6` |
| Pistachio | *Agonoscena pistaciae* | Pistachio psylla | Agrobit srl | 2.0 | `37d99b9a-1011-5702-8ae8-ea67e1780b96` |
| Pistachio | *Alternaria alternata* | Alternaria late blight | Agrobit srl | 2.0 | `6ebb0371-2d43-5b2f-8d7e-042ab0b18bd1` |
| Plum | *Anarsia lineatella* | Peach twig borer | Agrobit srl | 2.0 | `ae91b02b-43ec-5e4c-816b-cd03a4b3e5c8` |
| Plum | *Grapholita molesta* | Oriental fruit moth | Agrobit srl | 2.0 | `e25c51ce-4f7c-5963-9076-dbdcd22b1f18` |
| Plum | *Monilia spp* | Brown rot | Agrobit srl | 2.0 | `610aefe9-a23b-5f62-968a-a77c56d6bf05` |
| Potato | *Leptinotarsa decemlineata* | Colorado potato beetle | VLF | – | `816a97af-1e82-5447-81a0-e85398606bd4` |
| Potato | *Phytophthora infestans* | Potato late blight | VLF | – | `2a17a1ef-f7c5-54f8-a385-866ae899fbaf` |
| Sugar Beets | *Cercospora beticola* | Cercospora leaf spot | VLF | – | `70d0ebd7-1cd8-5b8f-a437-ad0dece61ce7` |
| Sugar Beets | *Erysiphe betae* | Sugar beet powdery mildew | VLF | – | `fd5ed85a-0bc2-537b-91ea-3fe2b4e03b50` |
| Vineyard | *Botrytis cinerea* | Grey mold | Agrobit srl | 2.0 | `f6eb0204-5516-5f5a-aea2-6456a819f280` |
| Vineyard | *Guignardia bidwelli* | Black rot | Agrobit srl | 2.0 | `b528c774-476a-5d24-abc5-dd7f0b5d8c5a` |
| Vineyard | *Phomopsis viticola* | Phomopsis cane and leaf spot | Agrobit srl | 2.0 | `bba60834-7a4d-5c44-a1f4-f3783513c9b0` |
| Vineyard | *Plasmopora viticola* | Downy mildew | Agrobit srl | 2.0 | `e7503f5f-e687-5078-b849-5b65ee2f4ab0` |
| Vineyard | *Uncinula necator* | Powdery mildew | Agrobit srl | 2.0 | `2b2b6a03-a359-5d5a-8a2b-40afa12596bb` |

## Example degree-day pests (OpenAgri Installer examples)

The OpenAgri Installer's example data (`python3 openagri.py examples`) adds five degree-day pests: olive fruit fly
(DACUOL), European grapevine moth (POLYBO), tomato leaf miner (GNORAB), codling moth (CARPPO) and Colorado potato beetle
(LPTNDE). Their degree-day stages are typical values from the literature, picked to show how the service works; only the
tomato leaf miner's cite a paper (Barrientos et al. 1998). They are examples, not reviewed models: validation `unknown`.
