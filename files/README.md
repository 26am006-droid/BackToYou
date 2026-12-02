# Campus Lost & Found

A single-file Flask + SQLite website where students post lost and found items,
get live notifications, and contact each other.

## Run locally
    pip install -r requirements.txt
    python lostfound.py
Open http://localhost:5000

## Deploy on Render
1. Push this repo to GitHub.
2. On render.com choose **New > Web Service** and connect the repo
   (or **New > Blueprint** to use `render.yaml`).
3. Build command: `pip install -r requirements.txt`
4. Start command: `gunicorn -w 1 --threads 8 lostfound:app`
5. Deploy, then open the `.onrender.com` link.

Use a single worker: live notifications keep their listeners in memory.

## Optional email alerts
Set these environment variables: `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`,
`SMTP_PASS`, `SMTP_FROM` (Gmail: `smtp.gmail.com`, `587`, App Password).

## Notes
- The free Render tier erases `lostfound.db` and `uploads/` on restart or redeploy.
  Add a persistent disk for real use.
- No email verification yet; add login before a public launch.
