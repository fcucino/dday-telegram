# Use an official Python image
FROM python:3.13-slim

# Set working directory
WORKDIR /app

# Install pipenv
RUN pip install --no-cache-dir pipenv

# Copy project files
COPY Pipfile Pipfile.lock* ./
COPY . .

# Install dependencies using Pipenv
RUN pipenv install --ignore-pipfile

# Default command (can be overridden by docker-compose)
CMD ["pipenv", "run", "python", "main.py"]
