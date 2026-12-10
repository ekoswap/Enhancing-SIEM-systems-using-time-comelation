# Schema C storage contract v1

The SQLite pilot stores one Event row per stable Session29 export identity.
The source and physical line are independently unique within the pinned pilot
source revisions. Host identity is the exact LANL computer token in the shared
anonymized namespace. A directed participation row is keyed by Event ID and
original source field. Equal source and destination hosts retain both roles.
Account and ProcessName postings are keyed by role and literal token. Edges
can express observed participation. Incident identity requires separate evidence.

The immutable evidence fields are raw UTF-8 bytes, original line, decoded
offset, raw SHA-256 and source revision via the cursor manifest. Time is an
integer in LANL seconds. Literal empty values and question marks remain in
evidence. Such values produce no participant posting. Unknown source, invalid
time, corrupted evidence and altered extract revision fail ingestion.

Each transaction commits original events, role rows and source cursor together.
The pilot cursor tracks selected record ordinal. A future full-source cursor
must carry full revision and physical source offset or verified restart locator.
The current SQLite file contains only engineering inputs. Before archival
import, separate access to the full raw store from an allowlisted development
reader under distinct OS/service principals. Shared file access would bypass
application-level view restrictions.
