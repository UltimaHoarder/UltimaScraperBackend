"""Upload a performer's downloaded media to file hosts (Mega, Gofile).

An upload is planned once: the performer's downloaded media, filtered by
content type, paid/free and media type, are packed into parts that each fit
one account's free space. Each part runs as one task of type ``upload`` on
any backend that can read the files (optionally pinned to chosen backends),
re-encoding videos first when asked. Accounts are the user's own or are
created on demand through a temporary mailbox.
"""
