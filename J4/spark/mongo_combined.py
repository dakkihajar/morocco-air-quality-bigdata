def upsert_combined_alert(database, city, event_date):
    heat_state = database["daily_heat"].find_one(
        {
            "_id": f"{city}:{event_date}",
            "vague_chaleur": True,
        }
    )

    if heat_state is None:
        return

    air_alert = database["alerts"].find_one(
        {
            "city": city,
            "date": event_date,
            "alert_type": {
                "$in": [
                    "pollution",
                    "poussieres",
                ]
            },
        },
        sort=[("eaqi", -1)],
    )

    if air_alert is None:
        return

    combined_id = f"combined:{city}:{event_date}"

    combined_document = {
        "_id": combined_id,
        "event_id": combined_id,
        "alert_type": "episode_combine",
        "city": city,
        "date": event_date,
        "air_alert_id": air_alert["_id"],
        "air_alert_type": air_alert["alert_type"],
        "eaqi": air_alert.get("eaqi"),
        "polluant_dominant": air_alert.get(
            "polluant_dominant"
        ),
        "tmax": heat_state.get("tmax"),
        "seuil_chaud": heat_state.get(
            "seuil_chaud"
        ),
        "jour_tres_chaud": heat_state.get(
            "jour_tres_chaud",
            False,
        ),
        "debut_vague": heat_state.get(
            "debut_vague"
        ),
        "fin_vague": heat_state.get(
            "fin_vague"
        ),
        "longueur_vague": heat_state.get(
            "longueur_vague"
        ),
    }

    database["alerts"].replace_one(
        {"_id": combined_id},
        combined_document,
        upsert=True,
    )
