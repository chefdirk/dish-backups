# dish-backups
Automated daily backups of dish recipe database

Elke nacht naar Google Drive:

- `dish-<datum>.sql.gz`: de volledige databank.
- `dish-bestanden-<datum>-<code>.tar.gz`: de foto's en pdf's (Supabase Storage), met `manifest.json`.
  Er komt enkel een nieuw bestand bij als er iets wijzigde; het nieuwste is dus altijd volledig.

- `dish-teamleader-<tijdstip>-<nummer>.tar` met een `.json` ernaast: het archief van Teamleader (bucket
  `teamleader`). Elke nacht enkel de nieuwe pdf's. Alle stukken samen vormen het archief: nooit een stuk wissen.

## Extra kopie bij Backblaze

`scripts/extra_kopie.py` zet dezelfde bestanden na elke back-up ook bij Backblaze B2 (Amsterdam), los van Google.
Elk bestand staat 90 dagen op slot (Object Lock, compliance): niemand kan het in die tijd wissen of wijzigen, ook
niet met de sleutel. Bestanden die blijven gelden, krijgen op tijd een nieuwe termijn. Het script wist nooit iets.
Is Google Drive weg, download de bestanden dan in Backblaze bij Browse Files en volg de stappen hieronder.

Nakijken: start de workflow met `proef` aan. Dan wordt de nieuwste dump teruggelezen en probeert het script een
testbestand te wissen.

## Terugzetten

Databank: pak uit en voer het bestand uit met `psql` op een leeg Supabase-project (Postgres 17).
Meldingen "already exists" over `storage` en `graphql` zijn normaal. De dump bevat geen rechten
(`--no-privileges`): kijk daarna de `grant` en `revoke` uit `supabase/migrations` van dish-recepten-v2 na.
Test nooit met een verbinding naar buiten: de geplande taken zitten mee in de dump.

Bestanden: pak uit en laad elke map op in de bucket met dezelfde naam. Het type staat in `manifest.json`.
Teamleader: pak alle stukken uit in volgorde van datum (een later stuk wint) en laad de map op in de bucket `teamleader`.
