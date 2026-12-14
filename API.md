# A list of APIs
A full list of APIs can be viewed [here](https://editor-next.swagger.io/?url=https://gist.githubusercontent.com/vlf-stefan-drobic/71d21b192db0b968278a48d6e5e6d9cb/raw/dd4bd697421dba235210040fa272a0bb1fbaaa5c/gistfile1.txt).

<h3> POST </h3>

```
/api/v1/login/access-token/
```

<h3> Request body: </h3>

```json
{
  "username": "user1",
  "password": "my_passWord3!"
}
```

<h3> Response body: </h3>

```json
{
  "access_token": "access_token",
  "token_type": "bearer"
}
```

<h3> POST </h3>

```
/api/v1/parcel/
```

<h3> Description </h3>

```
Create a parcel with the assigned latitude and longitude values.
```

<h3> Request body: </h3>

```json
{
  "name": "my_parcel_1",
  "latitude": 14.5,
  "longitude": 12.3
}
```

<h3> Response body: </h3>

```json
{
  "message": "Successfully created parcel!"
}
```

<h3> POST </h3>

```
/api/v1/parcel/wkt-format/
```

<h3> Description </h3>

```
Creates a parcel based on geometric data provided in the WKT format.
```

<h3> Request body: </h3>

```json
{
  "name": "my_parcel_2",
  "wkt_polygon": "POLYGON ((25.2 16.2, 16.2 16.15, 17.2 15.2, 20.1 20.1, 25.2 16.2))"
}
```

<h3> Response body: </h3>

```json
{
  "message": "Successfully created parcel!"
}
```

You can learn more about the WKT format standard [here](https://en.wikipedia.org/wiki/Well-known_text_representation_of_geometry) or [here](https://shapely.readthedocs.io/en/stable/reference/shapely.to_wkt.html#shapely.to_wkt).

<h3> POST </h3>

```
/api/v1/disease/
```

<h3> Description </h3>

```
Create a representation of a crop disease within the system.
```

The risk models of Agrobit's iAgro PDM package (their definition has an `engine`) are calculated by that package: their risk rows also carry `persistent_alert`, `optimal_conditions` and `meteo_imputed` (null for the other models), and their rules, scientific name and crop can't be changed through the API (409); their common name, label, note and source can. See [MODELS.md](MODELS.md).

`expert_reviewed` and `field_validated` need a `validation_note` and a GateKeeper platform admin (403 otherwise);
the answer then also shows `validation_set_by` and `validation_set_at`, recorded by the service.

`author` and `citation` are required for every new model (fuzzy risk models too); `version`, `license`,
`validation_status` (`unknown`, `literature`, `expert_reviewed` or `field_validated`), `validation_note` and
`model_uuid` are optional. See [MODELS.md](MODELS.md).

<h3> Request body: </h3>

```json
{
  "name": "Colorado potato beetle",
  "eppo_code": "LPTNDE",
  "base_gdd": 0,
  "description": "The Colorado potato beetle is a beetle known for being a major pest of potato crops.",
  "author": "Who made the model: company, institute or person (required)",
  "citation": "Where its values come from: a paper with DOI, a report or a web page (required)",
  "version": "1.0",
  "validation_status": "literature",
  "gdd_points": [
    {
      "start": 0,
      "end": 120,
      "description": "Not susceptible - do not treat"
    },
    {
      "start": 120,
      "end": 185,
      "description": "Most effective time to apply Btt"
    },
    {
      "start": 185,
      "end": 240,
      "description": "Most effective time to apply conventional pesticides"
    },
    {
      "start": 240,
      "end": 300,
      "description": "No recommendation found in documentation"
    },
    {
      "start": 300,
      "end": 400,
      "description": "No recommendation found in documentation"
    },
    {
      "start": 400,
      "end": 675,
      "description": "Not susceptible -- do not treat"
    }
  ]
}
```

<h3> Response body: </h3>

```json
{
  "id": "146f4148-72f1-49d8-9349-212a60263070",
  "name": "Colorado potato beetle",
  "eppo_code": "LPTNDE",
  "base_gdd": 0,
  "description": "The Colorado potato beetle is a beetle known for being a major pest of potato crops.",
  "model_uuid": "6f0e1d4c-2b4a-4f6e-9d1a-3c5b7a9e8f10",
  "version": "1.0",
  "author": "Who made the model",
  "citation": "Where its values come from",
  "license": null,
  "validation_status": "literature",
  "validation_note": null,
  "gdd_points": [
    {
      "start": 0,
      "end": 120,
      "description": "Not susceptible - do not treat"
    },
    {
      "start": 120,
      "end": 185,
      "description": "Most effective time to apply Btt"
    },
    {
      "start": 185,
      "end": 240,
      "description": "Most effective time to apply conventional pesticides"
    },
    {
      "start": 240,
      "end": 300,
      "description": "No recommendation found in documentation"
    },
    {
      "start": 300,
      "end": 400,
      "description": "No recommendation found in documentation"
    },
    {
      "start": 400,
      "end": 675,
      "description": "Not susceptible -- do not treat"
    }
  ]
}
```

<h3> GET </h3>

```
/api/v1/tool/calculate-gdd/parcel/{parcel_id}/model/{model_ids}/verbose/{from_date}/from/{to_date}/to/
```

<h3> Description </h3>

```
Calculate the growing degree days values for some pest models, on a parcel, withing a data interval.
```

<h3> Request body: </h3>

Nothing

<h3> Parameters: </h3>

```
from_date, to_date, parcel_id, model_ids
```

<h3> Response body: </h3>

```json
{
  "models": [
    {
      "name": "Colorado potato beetle",
      "eppo_code": "LPTNDE",
      "base_gdd": 0,
      "description": "The Colorado potato beetle is a beetle known for being a major pest of potato crops.",
      "gdd_values": [
        {
          "date": "2025-01-15",
          "gdd_value": 15,
          "accumulated_gdd": 15,
          "descriptor": "Not susceptible - do not treat"
        },
        {
          "date": "2025-01-16",
          "gdd_value": 5,
          "accumulated_gdd": 20,
          "descriptor": "Not susceptible - do not treat"
        },
        {
          "date": "2025-01-17",
          "gdd_value": 27,
          "accumulated_gdd": 47,
          "descriptor": "Not susceptible - do not treat"
        },
        {
          "date": "2025-01-18",
          "gdd_value": 30,
          "accumulated_gdd": 77,
          "descriptor": "Not susceptible - do not treat"
        },
        {
          "date": "2025-01-19",
          "gdd_value": 30,
          "accumulated_gdd": 107,
          "descriptor": "Not susceptible - do not treat"
        },
        {
          "date": "2025-01-20",
          "gdd_value": 30,
          "accumulated_gdd": 137,
          "descriptor": "Most effective time to apply Btt"
        }
      ]
    }
  ]
}
```

The above example is returned when querying with the following parameters: \
from_date - 2025-01-15 \
to_date - 2025-01-20 \
parcel and model ids - dependent on parcel upload and model creation.

<h3> POST </h3>

```
/api/v1/data/upload/
```

<h3> Description </h3>

```
This API expects a dataset in the form of a .csv file.
This .csv file must contain "date" and "time" as columns,
as well as at least one of the following columns in the request body.
```

Request body:

```
"parcel_location", "atmospheric_temperature", "atmospheric_temperature_daily_min",
"atmospheric_temperature_daily_max", "atmospheric_temperature_daily_average", "atmospheric_relative_humidity",
"atmospheric_pressure", "precipitation", "average_wind_speed", "wind_direction", "wind_gust",
"leaf_relative_humidity", "leaf_temperature", "leaf_wetness",
"soil_temperature_10cm", "soil_temperature_20cm", "soil_temperature_30cm", "soil_temperature_40cm",
"soil_temperature_50cm", "soil_temperature_60cm", "solar_irradiance_copernicus"
```

The date should look like this: "2024-10-10", "2024-09-05", etc. (YYYY-mm-dd), in python: (%Y-%m-%d) \
The time should look like this: "10:10:15", "01:15:59", "01:01:01", etc. (HH:MM:SS), in python: (%H:%M:%S)

An example of a dataset would look something like this: 

date;time;atmospheric_temperature,wind_direction \
2024-05-12;12:00:00;18;north \
2024-05-12;13:00:00;19;north-east \
2024-05-12;14:00:00;24;north

The order of the columns does not matter, another example of a valid dataset:

date;wind_direction;leaf_wetness;time \
2022-01-01;south;0.13;01:00:00 \
2022-01-01;south-west;0.14;02:00:00 \
2022-01-01;south-west;0.13;03:00:00

The API will ignore columns that are present in the dataset but aren't part of the list above.

An example of an invalid dataset: \
date;wind_direction \
2022-01-01;north \
2022-01-02;south

Reason: missing "time" column

Another example: \
date;leaf_wetness;time;leaf_temperature;leaf_density \
2021-03-03;1.25;12:00:00;11 \
2021-03-04;0.75;12:00:00;12 \
2021-03-05;0.68;12:00:00;eleven

Reasons:
1. The leaf_wetness metric can only be expressed as a value [0, 1], the first row shows 1.25 which is outside this range.
2. The last row has a leaf_temperature of "eleven" which will not be parsed, it should be "11".

Response example:

```json
{
    "msg": "Successfully uploaded file."
}
```

<h3> GET </h3>

```
/api/v1/pest-model/
```

<h3> Description </h3>

```
Return a list of pest models that have been created.
```

Request body:

Nothing

Response example:

```json
{
  "pests": [
    {
      "id": "9bf91b39-04eb-4446-9139-f7181da6f31f",
      "name": "Περονόσπορος, Plasmopara viticola",
      "description": "Uncinula necator (syn. Erysiphe necator) is a fungus that causes powdery mildew of grape. It is a common pathogen of Vitis species, including the wine grape, Vitis vinifera",
      "geo_areas_of_application": "((30.123 10.32454, 40.345 40.1234563, 20.9675 40.67854, 10.23508 20.23578, 30.23465584 10.16938))"
    },
    {
      "id": "c15b5f4b-4881-4760-ab2e-3ca5090e8493",
      "name": "Botrytis cinerea",
      "description": "Botrytis cinerea (Ascomycota) infects over 200 plant species, causing grey mould, evident on the surface as grey fluffy mycelium. Worldwide, it causes annual losses of $10 billion to $100 billion.",
      "geo_areas_of_application": "POLYGON ((-60.0870329 -12.9315478, -61.5073816 -25.3204334, -62.6987366 -24.5766272, -64.1853669 -24.0497260, -67.7152546 -27.4752321, -68.4190340 -26.9510818, -67.6018452 -21.5489551, -64.3083560 -21.6772242, -63.1471630 -21.9415438, -64.1137279 -14.2398013, -60.0870329 -12.9315478))"
    }
  ]
}
```

<h3> POST </h3>

```
/api/v1/pest-model/
```

<h3> Description </h3>

```
Create an empty pest model that requires rules to be assigned for it's definition.
```

Request body:

```json
{
  "name": "Phytophthora sojae",
  "description": "Phytophthora sojae is an oomycete pathogen of soybean, classified in the kingdom Stramenopiles. It causes 'damping off' of seedlings and root rot of older plants.",
  "geo_areas_of_application": "POLYGON ((25.2 16.2, 16.2 16.15, 17.2 15.2, 20.1 20.1, 25.2 16.2))",
  "cultivations": [ "soybean", "bluebonnet", "lupinus albus" ]
}
```

Response example:

```json
{
  "id": "9489c55a-847c-4cd2-8392-ddc72b549ec4",
  "name": "Phytophthora sojae",
  "description": "Phytophthora sojae is an oomycete pathogen of soybean, classified in the kingdom Stramenopiles. It causes 'damping off' of seedlings and root rot of older plants.",
  "geo_areas_of_application": "POLYGON ((25.2 16.2, 16.2 16.15, 17.2 15.2, 20.1 20.1, 25.2 16.2))"
}
```

This pest model can then be assigned rules via the POST /rule/ API.

<h3> POST </h3>

```
/api/v1/tool/calculate-risk-index/weather/{parcel_id}/model/{model_ids}/verbose/
```


<h3> Description </h3>

```
Calculate the risk index values for some pest models and a parcel, within an date interval.
```

Path parameters:
1. parcel_id: the id of the parcel that you wish to use for this calculation.
2. model_ids: a list of uuids (uuid-v4) that correspond to the pest_models that you wish to calculate for.

Request body:

Nothing

Response example:

```json
{
  	"@context":
		{
			"ocsm": "https://w3id.org/ocsm/",
			"fsm": "http://www.farmtopia.com/ontology/farmtopia#",
			"foodie": "http://foodie-cloud.com/model/foodie#",
			"saref": "https://saref.etsi.org/core/"
		},
  	"@graph": [
	  	{
			"@id": "urn:openagri:pestModel:101",
			"@type": "ocsm:AIPestDetectionModel",
			"fsm:eppoCode": "UNCINE",
			"foodie:description": "Uncinula necator (syn. Erysiphe necator) is a fungus that causes powdery mildew of grape. It is a common pathogen of Vitis species, including the wine grape, Vitis vinifera",
			"ocsm:hasPredictedInfestationRisks": [
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360259a",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T01:00:00",
					"ocsm:hasRiskLevel": "Low"
				},
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360259b",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T02:00:00",
					"ocsm:hasRiskLevel": "High"
				},
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360259c",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T03:00:00",
					"ocsm:hasRiskLevel": "Medium"
				}
			],
			"ocsm:basedOnWeatherDataset": {
				"@id":"urn:openagri:weatherDataset:1234",
				"@type": "ocsm:WeatherDataset"
			}
		},
		{
			"@id": "urn:openagri:pestModel:102",
			"@type": "ocsm:AIPestDetectionModel",
			"fsm:eppoCode": "PLASVI",
			"foodie:description": "Plasmopara viticola, the causal agent of grapevine downy mildew, is a heterothallic oomycete that overwinters as oospores in leaf litter and soil.",
			"ocsm:hasPredictedInfestations": [
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360250a",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T01:00:00",
					"ocsm:hasRiskLevel": "High"
				},
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360250b",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T02:00:00",
					"ocsm:hasRiskLevel": "High"
				},
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360250c",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T03:00:00",
					"ocsm:hasRiskLevel": "High"
				}
			],
			"ocsm:basedOnWeatherDataset": {
				"@id":"urn:openagri:weatherDataset:1234",
				"@type": "ocsm:WeatherDataset"
			}
		}
	]
}
```

This API returns a [JSON-LD](https://json-ld.org/playground/), an example of which you can view [here](https://github.com/openagri-eu/OCSM/blob/main/examples/pest-infestation-risk.jsonld). \
The main bit of information about the risk infestation metric can be found within the "ocsm:hasPredictedInfestations" type key. \
This object holds the "ocsm:hasRiskLevel" key which will have either "Low", "Medium" or "High" depending on the results of the calculations.

<h3> POST </h3>

```
api/v1/tool/calculate-risk-index/weather/{parcel_id}/model/{model_ids}/high/
```

<h3> Description </h3>

```
Same as the above api, except this one shows only high risk index values.
```

Path parameters:
1. parcel_id: the id of the parcel that you wish to use for this calculation.
2. model_ids: a list of uuids (uuid-v4) that correspond to the pest_models that you wish to calculate for.

Request body:

Nothing

Response example:

```json
{
  	"@context":
		{
			"ocsm": "https://w3id.org/ocsm/",
			"fsm": "http://www.farmtopia.com/ontology/farmtopia#",
			"foodie": "http://foodie-cloud.com/model/foodie#",
			"saref": "https://saref.etsi.org/core/"
		},
  	"@graph": [
	  	{
			"@id": "urn:openagri:pestModel:101",
			"@type": "ocsm:AIPestDetectionModel",
			"fsm:eppoCode": "UNCINE",
			"foodie:description": "Uncinula necator (syn. Erysiphe necator) is a fungus that causes powdery mildew of grape. It is a common pathogen of Vitis species, including the wine grape, Vitis vinifera",
			"ocsm:hasPredictedInfestationRisks": [
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360259b",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T02:00:00",
					"ocsm:hasRiskLevel": "High"
				}
			],
			"ocsm:basedOnWeatherDataset": {
				"@id":"urn:openagri:weatherDataset:1234",
				"@type": "ocsm:WeatherDataset"
			}
		},
		{
			"@id": "urn:openagri:pestModel:102",
			"@type": "ocsm:AIPestDetectionModel",
			"fsm:eppoCode": "PLASVI",
			"foodie:description": "Plasmopara viticola, the causal agent of grapevine downy mildew, is a heterothallic oomycete that overwinters as oospores in leaf litter and soil.",
			"ocsm:hasPredictedInfestations": [
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360250a",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T01:00:00",
					"ocsm:hasRiskLevel": "High"
				},
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360250b",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T02:00:00",
					"ocsm:hasRiskLevel": "High"
				},
				{
					"@id": "urn:openagri:pestPrediction:72d9fb43-53f8-4ec8-a33c-fa931360250c",
					"@type": "fsm:PestInfestationRisk",
					"saref:hasTimestamp": "2024-08-31T03:00:00",
					"ocsm:hasRiskLevel": "High"
				}
			],
			"ocsm:basedOnWeatherDataset": {
				"@id":"urn:openagri:weatherDataset:1234",
				"@type": "ocsm:WeatherDataset"
			}
		}
	]
}
```

<h3> GET </h3>

```
/api/v1/rule/
```

<h3> Description </h3>

```
Returns a list of rules that are present in the system.
```

Request body:

Nothing

Response example:

```json
{
  "rules": [
    {
      "id": "1",
      "name": "Plasmopara viticola",
      "description": "The causal agent of grapevine downy mildew",
      "conditions": [
        {
          "unit_id": 5,
          "operator_id": 1,
          "value": 80.0
        },
        {
          "unit_id": 1,
          "operator_id": 4,
          "value": 10.0
        },
        {
          "unit_id": 7,
          "operator_id": 5,
          "value": 10.0
        }
      ]
    },
    {
      "id": "2",
      "name": "Plasmopara viticola",
      "description": "The causal agent of grapevine downy mildew",
      "conditions": [
        {
          "unit_id": 5,
          "operator_id": 1,
          "value": 80.0
        },
        {
          "unit_id": 1,
          "operator_id": 1,
          "value": 10.0
        },
        {
          "unit_id": 1,
          "operator_id": 2,
          "value": 20.0
        },
        {
          "unit_id": 7,
          "operator_id": 5,
          "value": 10.0
        }
      ]
    }
  ]
}
```

This API returns a list of all rules stored in the system. \
Rules make up a pest model, but they can also be added separately.

The above rules, translated into a more human-readable format: \
1. H > 80% AND T <= 10 AND P == 10 \
2. H > 80% AND 10 < T <= 20 AND P == 10

Where: 
1. H = Humidity
2. T = Atmospheric temperature
3. P = Precipitation

<h3> POST </h3>

```
/api/v1/rule/
```

<h3> Description </h3>

```
Create a rule for some pest model.
```

Request body:

```json
{
  "name": "example rule",
  "description": "my example rule",
  "probability_value": "low",
  "pest_model_id": "23cfdd48-f564-44a1-922a-e8c972fc5eac",
  "conditions": [
    {
      "unit_id": 5,
      "operator_id": 1,
      "value": 80
    },
    {
      "unit_id": 1,
      "operator_id": 1,
      "value": 10
    }
  ]
}
```

Response example:
```json
{
    "id": 1,
    "name": "my_rule",
    "description": "my_description",
    "conditions": [
        {
            "unit_id": 1,
            "operator_id": 1,
            "value": 51
        },
        {
            "unit_id": 2,
            "operator_id": 2,
            "value": 12
        }
    ]
}
```

This API creates a single rule that is added to an existing pest model.
