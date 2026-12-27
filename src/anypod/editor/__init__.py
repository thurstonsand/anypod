"""anypod's transcript editor: a model that fixes name spellings and names speakers.

Once per transcribed episode, with nobody waiting, the editor reads the whole
transcript and corrects it through three tools of its own, ``fix_spelling``,
``name_speaker`` and ``move_passage``. ``prompt`` holds every word the model
reads, ``agent`` runs one edit, ``models`` reaches the providers, and
``queue`` edits one episode at a time in the background. ``chapters`` runs the
same model over a transcript to write the episode's chapters, with its words
in ``chapters_prompt``. Nothing of it is on MCP or REST.
"""
