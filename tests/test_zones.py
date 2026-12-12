from taxi_pipeline.gold.zones import load_zones, zone_frame


def test_seed_covers_the_77_community_areas():
    zones = load_zones()

    assert [zone.community_area for zone in zones] == list(range(1, 78))
    assert (zones[7].name, zones[31].name, zones[75].name) == ("Near North Side", "Loop", "O'Hare")


def test_display_names_match_the_official_names():
    for zone in load_zones():
        assert zone.name.upper().replace("'", "") == zone.official_name


def test_zone_frame_has_one_row_per_area(spark):
    frame = zone_frame(spark)

    assert frame.count() == 77
    assert frame.select("community_area").distinct().count() == 77
    assert frame.schema["community_area"].dataType.typeName() == "integer"
