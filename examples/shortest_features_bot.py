// Shortest-syntax feature tour. Run with: PYTHONPATH=src python -m ll_py.cli examples/shortest_features_bot.py
/start "Welcome. Send /help, /photo, or /album."
/help "Send ordinary text to echo it; use /photo or /album to try media." HTML mute
text "You wrote: {text}"
callback_query:approve "Approved" alert
inline_query []
/photo "Example photo" https://example.com/photo.jpg
/document "Example document" https://example.com/guide.pdf
/location 16.8409 96.1735
/poll "Tea or coffee?" [Tea, Coffee]
/album [photo:https://example.com/a.jpg, video:BAACAg]
/welcome "A message followed by media" | photo:https://example.com/a.jpg "Caption"
/reply "Replying to the incoming message"
/forward
/copy
/chat-title "A title supplied by the bot"
