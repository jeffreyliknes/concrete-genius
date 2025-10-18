# 🧠 Concrete Genius Lead-Gen Pipeline — Context for Codex

## Environment and Overview

This project is designed to automate and scale lead generation for Concrete Genius, a company specializing in concrete construction services. The pipeline leverages a FastAPI server to handle requests, a batch runner to process leads in bulk, and integration with a Google Sheet to store and update lead data.

## FastAPI Server

The FastAPI server acts as the main interface for the lead-gen pipeline. It exposes endpoints that allow for:

- Receiving new lead requests.
- Triggering batch processing of leads.
- Fetching status and results of lead generation tasks.

The server is designed to handle concurrent requests efficiently and provides JSON responses for easy integration with other systems.

## Batch Runner

The batch runner is a separate process or service that:

- Processes multiple leads in batches to optimize API usage and speed.
- Interacts with external services (e.g., Google Maps API, lead enrichment APIs) to gather detailed information about each lead.
- Updates the Google Sheet with the enriched data once processing is complete.

This component is crucial for scaling the lead generation process and ensuring data accuracy.

## Google Sheet Integration

A Google Sheet serves as the central repository for lead data. Key features include:

- Storing raw leads and enriched lead information.
- Allowing manual review and edits by the Concrete Genius team.
- Providing a simple interface for monitoring lead generation progress.

The integration uses Google Sheets API for reading and writing data programmatically.

## Codex Goals

When assisting with this project, Codex should:

- Understand the flow between the FastAPI server, batch runner, and Google Sheet.
- Write clean, efficient, and well-documented Python code.
- Handle API interactions securely, including managing API keys and sensitive data.
- Ensure robust error handling and logging for easier debugging.
- Facilitate scalability and maintainability in code design.

This context should guide all code generation and modification tasks related to the Concrete Genius lead-gen pipeline.
