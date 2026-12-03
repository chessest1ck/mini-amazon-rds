FROM postgres:17
COPY 10-minirds.sh /docker-entrypoint-initdb.d/
COPY entrypoint.sh /usr/local/bin/minirds-entrypoint.sh
RUN chmod 755 /usr/local/bin/minirds-entrypoint.sh /docker-entrypoint-initdb.d/10-minirds.sh
ENTRYPOINT ["minirds-entrypoint.sh"]