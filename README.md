# CRM Lead-to-Meeting Workflow

A lead can fill out a form and still never make it onto the calendar. I wanted to show how I’d find where that handoff broke, recover the lead, and make sure the recovery didn’t create a duplicate booking.

## The production work behind this project

I led an eight-week rollout of a lead-to-meeting workflow using n8n, Salesforce, HubSpot, and REST APIs. It used GPT-4 to qualify incoming leads, pull key details from their messages, and draft replies. After rollout, first response went from hours to under five minutes, and bookings increased by about 25%.

## What this repo demonstrates

This is a sandbox version of the workflow. The CRM and calendar are simulated, so you can test failure and recovery without touching a live system.

- If the same lead arrives twice, the workflow avoids creating a second booking.
- If an integration times out after saving a record, retrying doesn’t create another one.
- When a step needs manual attention, the workflow raises an alert and records the replay so the team can see what was recovered.

All 11 local tests passed. In the [sample incident run](incident-report.json), three synthetic leads ended with three unique bookings, one alert, and one logged replay. The response-time and booking improvements above came from the earlier production rollout, not this run.

## Try it locally

1. Download and unzip the [full project](lead-to-meeting-workflow-source.zip).
2. Follow the README inside the bundle to run the workflow, replay the sample incident, and run the tests.
3. To review the code without downloading, start with [the workflow engine](workflow-engine.py).

## Where I’d start with a business

I’d start with one form, one CRM pipeline, and one calendar. First, I’d find where leads are stalling and measure the current response time. After fixing that handoff, I’d compare response time and qualified bookings per 100 leads. That shows whether the change is helping the business, not just whether the automation ran.

[Read the pilot plan and what I’d measure](BUSINESS_VALUE.md).
