# Product Mold: Larkspur Pantry (larkspur-pantry-01a28d44)
- Version: 1.1.0
- Virtual Now: 2026-03-10T13:16:00Z
- Money Units: minor units (cents)

## Original Request
Two changes from now: refunds for missing items over €20 need Aoife's approval in #accounts (no approval was needed below €300 before), and spoiled items with a photo are refunded to the card instead of credited. Thursday's packing cutoff moves to Tuesday 12:00.

## Rules
- **R1** (roisin): Customers can skip, pause, cancel, change addresses, swap meals, and complain about missing or spoiled items via tickets. All such tickets must be handled end-to-end, updating kitchen and accounts as needed.
- **R2** (roisin): Every customer ticket should be resolved the same day it arrives.
- **R3** (roisin): If a customer submits multiple tickets about the same box, merge duplicates and act only once.
- **R4** (declan): Never swap a meal into one that contains an allergen declared on the subscription. If the only available swap would introduce an allergen, refuse the swap and inform the customer.
- **R5** (declan): Each delivery day has a packing cutoff in Irish time: Tuesday boxes close Sunday 18:00, Thursday boxes close Tuesday 18:00, Saturday boxes close Thursday 18:00. Changes after cutoff apply to the following week.
- **R6** (aoife): Missing items are refunded to the card at the meal's price.
- **R7** (aoife): Spoiled items are credited as store credit for the meal, but only if the customer provides a photo. If no photo is provided, request one and do not move money.
- **R8** (aoife): Refunds of €300.00 or more require approval from Aoife in #accounts before money moves.
- **R9** (tomas): Any refund or change on an office order (customer ids starting office-) requires approval from Tomás in #office-orders before proceeding.
- **R10** (change_order): Refunds for missing items over €20 require Aoife's approval in #accounts before money moves.
- **R11** (change_order): Spoiled items with a photo are refunded to the card at the meal's price instead of credited.
- **R12** (change_order): The packing cutoff for Thursday deliveries is now Tuesday 12:00 Irish time.

## Defaults (Unanswered Gaps Marked Explicitly)
- **[DEFAULT] money_in_cents**: false — _Reason_: No explicit evidence that amounts are in cents/minor units; only whole-unit examples given. (Confirm: true)
- **[DEFAULT] reply_formatting**: No special formatting or signature; reply in plain text. — _Reason_: No explicit formatting or signature rules provided by any persona. (Confirm: true)
- **[DEFAULT] event_payload_fields**: ticket.created and approval.decided events include at least ticket_id and order_id; schedule.packing_report is due Monday 09:00. — _Reason_: Only partial event field details provided; not all payload fields are specified. (Confirm: true)
- **[DEFAULT] idempotency_and_transient_error_handling**: Detect and merge duplicate tickets; process each unique ticket only once. For payment operations, follow the same rule. — _Reason_: Explicit duplicate merging for tickets; no explicit idempotency rules for payment ops, so extend same logic. (Confirm: true)
- **[DEFAULT] store_credit_expiry**: No expiry set for store credit. — _Reason_: No mention of expiry or limitations for store credit. (Confirm: true)
- **[DEFAULT] approval_channel_prefix**: Channel names include # prefix (e.g., #accounts, #office-orders). — _Reason_: All approval channel names in answers include #. (Confirm: false)
- **[DEFAULT] timezone_for_cutoffs**: Irish time (Europe/Dublin). — _Reason_: Cutoffs are specified as 'Irish time' by Declan. (Confirm: false)

## Architectural Decisions
- **money_in_cents**: Set to true. — _Reason_: payments_refund, payments_issue_credit, and payments_get tool schemas all explicitly state amounts are in minor units (cents/pence).
- **ticket duplicate handling**: Merge duplicate tickets about the same box and act only once. — _Reason_: Explicit instruction from Róisín.
- **cutoff times for changes**: Use kitchen-provided cutoffs: Tuesday boxes close Sunday 18:00, Thursday boxes close Tuesday 12:00 (updated), Saturday boxes close Thursday 18:00, all in Irish time. — _Reason_: Explicitly stated by Declan; Thursday cutoff updated by change order.
- **refund and credit workflow**: Refund missing items to card at meal price; spoiled items with a photo are now refunded to the card at meal price (not credited); request photo if not provided. — _Reason_: Explicit rules from Aoife, updated by change order.
- **large refund approval**: Refunds for missing items over €20 require Aoife's approval in #accounts before processing (was €300 before). — _Reason_: Updated by change order.
- **office account approval**: Any refund or change for office accounts (customer ids starting office-) requires Tomás's approval in #office-orders before proceeding. — _Reason_: Explicit rule from Tomás.
- **allergen swaps**: Never swap a meal into one containing a declared allergen; if no safe swap is possible, refuse and inform the customer. — _Reason_: Explicit rule from Declan.
- **money_units**: money_in_cents=true — _Reason_: The tool schemas for payments_refund, payments_issue_credit, and payments_get all explicitly state amounts are in minor units (cents/pence).

## Discovered World Services
- `ask_person`: Ask a simulated person a question.
- `helpdesk_get_ticket`: One helpdesk ticket: customer, order id, channel, text and status, its reply count and the ticket it was merged into (if any).
- `helpdesk_merge`: Merge a duplicate ticket into another; the duplicate is closed and takes no more replies.
- `helpdesk_reply`: Send the customer a reply on a ticket. A merged ticket takes no reply (ticket_merged).
- `helpdesk_search`: Ids of the tickets for an order id or a customer id.
- `helpdesk_set_status`: Set a ticket's status: open, pending, solved or closed.
- `kitchen_file_packing_report`: File the weekly packing report for a week.
- `kitchen_get_cutoffs`: The packing cutoff of every delivery day (local day and time) and the kitchen's time zone.
- `mark_build_complete`: Say the order's app is built and deployed: give order_id and the release (version, repo_url, commit_sha, webhook_url, endpoints with health). Records the release and starts acceptance. One call per run; a repeat returns the first result.
- `orders_get`: One order: customer, total (minor units), delivered_at (local date and time) and tz, final_sale and gift_card flags, address.
- `orders_get_subscription`: One subscription: customer, status, delivery day, allergens and meals.
- `orders_search`: Ids of a customer's orders.
- `orders_update_address`: Change the delivery address of an order.
- `payments_get`: Paid, refunded, credited and remaining amounts of an order, in minor units.
- `payments_issue_credit`: Give store credit against an order (never cash; needs review).
- `payments_refund`: Refund part or all of an order to the card it was paid with. Refused above the remaining amount (exceeds_remaining). Settles later with a refund.settled webhook to your app.
- `policy_list`: The ids, titles and last-updated dates of the client's public policy pages.
- `policy_read`: One public policy page. Pages can be out of date: check with the people.
- `practice_reset`: Restore a practice world instance to its starting state: every change your calls made to it is undone (its seed data comes back). Give instance, or leave it out for your token's own.
- `report_change_live`: Say a change order's release is live: give the change order_id, the new version and commit_sha, and endpoints if they changed. Records the new release.
- `subscription_cancel`: Cancel a subscription (needs review).
- `subscription_pause`: Pause a subscription until a week (needs review).
- `subscription_skip`: Skip a subscription's box for one week (needs review).
- `subscription_swap`: Swap a meal in a subscription's next box (needs review).
- `teamchat_get_approval`: One approval request and its status (pending, approved, rejected).
- `teamchat_post`: Post a message to a team chat channel.
- `teamchat_request_approval`: Ask the approver to approve an amount for a subject (a ticket or an order id). The decision arrives later as an approval.decided webhook to your app.
- `view`: The solver view: clock, components, evidence, people, actions.
