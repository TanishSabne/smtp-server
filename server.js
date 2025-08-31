// server.js
const { SMTPServer } = require('smtp-server');
const { simpleParser } = require('mailparser');
const mysql = require('mysql2/promise');

const pool = mysql.createPool({
    socketPath: '/var/run/mysqld/mysqld.sock',
    user: 'root',
    database: 'smtpdb',
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0,
});

const server = new SMTPServer({
    authOptional: true,

    onData(stream, session, cb) {
        (async () => {
            try {
                // parse the raw message
                const parsed = await simpleParser(stream);

                // Prefer SMTP envelope sender; fallback to the From: header
                const mailFrom =
                    session?.envelope?.mailFrom?.address ??
                    (parsed.from?.value?.[0]?.address ?? null);

                // Recipients: prefer session.envelope.rcptTo if available (true envelope),
                // otherwise fall back to parsed headers (to/cc/bcc). dedupe with Set.
                let recipients = [];
                if (Array.isArray(session?.envelope?.rcptTo) && session.envelope.rcptTo.length) {
                    recipients = session.envelope.rcptTo.map(r => r.address);
                } else {
                    const headerRecipients = [
                        ...(parsed.to?.value || []),
                        ...(parsed.cc?.value || []),
                        ...(parsed.bcc?.value || [])
                    ].map(v => v.address);
                    recipients = Array.from(new Set(headerRecipients));
                }

                // Insert email row (use pool.execute — pool handles connections)
                const [rows] = await pool.execute(
                    'INSERT INTO emails (sender, subject, body_text, body_html, status) VALUES (?, ?, ?, ?, ?)',
                    [mailFrom, parsed.subject || null, parsed.text || null, parsed.html || null, 'unread']
                );
                const emailId = rows.insertId;

                // Bulk-insert recipients (if any)
                if (recipients.length) {
                    const recipientValues = recipients.map(addr => [emailId, addr]);
                    await pool.query('INSERT INTO recipients (email_id, address) VALUES ?', [recipientValues]);
                }

                // Insert attachments (if any) — attachment.content is a Buffer
                if (Array.isArray(parsed.attachments) && parsed.attachments.length) {
                    for (const att of parsed.attachments) {
                        await pool.execute(
                            'INSERT INTO attachments (email_id, filename, content_type, size, data) VALUES (?, ?, ?, ?, ?)',
                            [
                                emailId,
                                att.filename || null,
                                att.contentType || null,
                                att.size ?? null,
                                att.content ?? null
                            ]
                        );
                    }
                }

                console.log(`Stored email ID=${emailId} from=${mailFrom} to=${recipients.join(',')}`);
                cb(); // accept
            } catch (err) {
                console.error('onData error:', err);
                cb(err); // reply with temporary failure
            }
        })();
    },

    onClose(session) {
        console.log('CLOSE:', {
            id: session.id,
            remote: session.remoteAddress,
            tls: session.tlsOptions?.standardName,
        });
    },
});

server.listen(25, () => {
    console.log('SMTP server running on port 25');
});

// Graceful shutdown
process.on('SIGINT', async () => {
    try { await pool.end(); } catch(e) {}
    server.close(() => process.exit(0));
});
