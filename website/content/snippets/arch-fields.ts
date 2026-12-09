// Alice and Bob edit the same issue at the same moment.
// A save sends only the fields that changed.

// Alice
issue.title = "Fix checkout on Safari 18";
await issue.save(); // sends { title }

// Bob
issue.status = "doing";
await issue.save(); // sends { status }

// Every copy ends up with the new title and the new status.
