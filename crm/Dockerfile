# specifies the base image for the Docker container
FROM python:3.10-slim

# sets the working directory
WORKDIR /app

# copies all the files from current directory on the host machine to the '/app'
# directory of the container
COPY . .

# executes the shell command and installs the python packages listed in the txt file
RUN pip install --no-cache-dir -r requirements.txt

# commands that will be run when the container is started from this image
CMD ["python", "main.py"]
