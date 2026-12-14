# Streaming watch

Shows what each streaming service carries in the US, and what is new on it, so you can keep up without subscribing.

- **New**: titles added to each service (last 7, 30 or 45 days), shows with episodes from the last 2 weeks, and movies or series that premiered in the last 60 days.
- **Browse**: the full catalog per service, or every service at once, with search, Movies/TV, genre and sort.
- **Left**: titles that dropped off a service in the last 45 days.
- **Watchlist**: star anything; it shows which service covers the most of your list. Saved on your device only.

## How it works

`scripts/refresh.mjs` runs once a day in GitHub Actions. It asks TMDB (whose streaming data comes from JustWatch) for every title on each service, compares with yesterday, and writes `data/new.json` plus one catalog file per service in `data/svc/`. The page reads those files, so no API key ever reaches the browser.

"Added" means the first day this tracker saw the title on that service. On the very first run everything is recorded as already there, so the Just added list starts filling from day two.

## Setup

1. Make a new GitHub repo and upload everything in this folder (keep the `.github` folder).
2. Repo **Settings > Secrets and variables > Actions > New repository secret**: name `TMDB_API_KEY`, value your TMDB API key (the same one from your horror tracker works).
3. **Settings > Pages**: deploy from the `main` branch, root folder.
4. **Actions** tab > *Refresh streaming data* > **Run workflow** to fill the data now instead of waiting for tomorrow.
5. Open `https://<your-user>.github.io/<repo>/streaming_watch.html`.

## Changing services

Edit `scripts/services.json`. Each service lists TMDB provider ids, with a name pattern as backup. Each run's log prints the provider name it matched (for example `Netflix: provider 8 "Netflix"`), so check the first run's log to confirm. Ids for other services are in TMDB's provider list: `https://api.themoviedb.org/3/watch/providers/tv?watch_region=US&api_key=YOUR_KEY`.

## Notes

- If a service's catalog comes back less than 70% of the size of the last run, the script assumes a bad fetch and keeps the previous data rather than marking thousands of titles as gone.
- A title that drops off and comes back within 14 days keeps its original added date, so flickering listings don't show up as new.
- This product uses the TMDB API but is not endorsed or certified by TMDB.
