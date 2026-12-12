from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("django_ox", "0008_waiting"),
    ]

    # Nullable with no default on purpose. A producer still on 1.10.0 inserts
    # rows without naming the column. A NOT NULL column would refuse those
    # inserts once the schema editor has dropped the default it added the
    # column with, as PostgreSQL's does, and a default of any kind would make
    # SQLite rebuild the whole table under its write lock.
    # Unapplying drops whatever metadata the rows hold.
    operations = [
        migrations.AddField(
            model_name="oxtask",
            name="metadata",
            field=models.JSONField(blank=True, null=True),
        ),
    ]
