# fetch1min
Downloads Angel One 1-minute candles (2020 -> today) for all NSE EQ stocks in 6-hour GitHub Actions slices,
moving each finished stock to Google Drive (gdrive:intraday_1min). Resumes via _done.txt on Drive.
Secrets needed: ANGEL_API_KEY, ANGEL_CLIENT_ID, ANGEL_PIN, ANGEL_TOTP_SECRET, RCLONE_CONF_B64.
