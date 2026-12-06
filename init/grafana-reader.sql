-- Compte de lecture seule pour Grafana.
-- Idempotent : peut etre rejoue sur une base existante.
-- La variable psql :reader_pwd doit etre fournie par l'appelant
-- (postgres-init.sh ou scripts/apply-postgres-reader.sh, via -v).
--
-- CORRECTION (audit) : l'ancienne version utilisait :'reader_pwd'
-- a l'interieur d'un bloc DO $$ ... $$. psql n'interpole JAMAIS les
-- variables a l'interieur d'une chaine (y compris dollar-quoted) :
-- le mot de passe n'etait donc pas substitue. Ici, format() avec %L
-- echappe correctement le mot de passe, et \gexec execute la requete
-- generee. Le mot de passe n'est jamais ecrit en clair dans ce fichier.
\set ON_ERROR_STOP on

-- Creation (si absent) ou mise a jour du mot de passe (si present).
-- Note : `SELECT ... WHERE ...` sans FROM est invalide en SQL ;
-- on utilise donc CASE (qui renvoie NULL si la condition est fausse,
-- et \gexec n'execute rien pour une valeur NULL).
SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader')
  THEN format('CREATE ROLE grafana_reader LOGIN PASSWORD %L', :'reader_pwd') END
\gexec

SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader')
  THEN format('ALTER ROLE grafana_reader WITH PASSWORD %L', :'reader_pwd') END
\gexec

-- Le compte ne doit pas etre superutilisateur ni pouvoir creer des roles.
ALTER ROLE grafana_reader NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

-- Connexion a la base et usage du schema.
GRANT CONNECT ON DATABASE smart_parking TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;

-- Lecture des tables existantes.
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;

-- Lecture des futures tables creees par parkingadmin (export Spark).
ALTER DEFAULT PRIVILEGES FOR ROLE parkingadmin IN SCHEMA public
  GRANT SELECT ON TABLES TO grafana_reader;

-- Le compte ne doit pas ecrire, meme via les droits herites de PUBLIC :
-- on lui retire explicitement tout droit d'ecriture, et on retire a
-- PUBLIC le droit de creer des objets dans le schema public.
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM grafana_reader;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM grafana_reader;
