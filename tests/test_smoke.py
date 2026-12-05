from src.config import Settings


def test_settings_db_url():
    settings = Settings(
        db_host="db",
        db_port=5432,
        db_user="telecom",
        db_password="secret",
        db_name="telecom_db",
    )
    expected = "postgresql+psycopg2://telecom:secret@db:5432/telecom_db"
    assert settings.db_url == expected
