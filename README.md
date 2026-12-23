# dish-backups
Automated daily backups of dish recipe database

Elke nacht naar Google Drive:

- `dish-<datum>.sql.gz`: de volledige databank.
- `dish-bestanden-<datum>-<code>.tar.gz`: de foto's en pdf's (Supabase Storage), met `manifest.json`.
  Er komt enkel een nieuw bestand bij als er iets wijzigde; het nieuwste is dus altijd volledig.

## Terugzetten

Databank: pak uit en voer het bestand uit met `psql` op een leeg Supabase-project (Postgres 17).
Meldingen "already exists" over `storage` en `graphql` zijn normaal. De dump bevat geen rechten
(`--no-privileges`): kijk daarna de `grant` en `revoke` uit `supabase/migrations` van dish-recepten-v2 na.
Test nooit met een verbinding naar buiten: de geplande taken zitten mee in de dump.

Bestanden: pak uit en laad elke map op in de bucket met dezelfde naam. Het type staat in `manifest.json`.
